use crate::dsl::dsl_parser::Step;
use crate::engine::context::VuContext;
pub use crate::engine::grpc::GrpcExecutor;
use anyhow::Result;
use async_trait::async_trait;
use reqwest::Method;
use std::collections::HashMap;

/// Represents a standardized response from any protocol (HTTP, Kafka, DB, etc.)
#[derive(Debug, Clone)]
pub struct ProtocolResponse {
    pub status_code: u16,
    pub latency_ms: u64,
    pub headers: HashMap<String, String>,
    pub body_json: Option<serde_json::Value>,
    pub body_text: Option<String>,
    pub body_bytes: Option<Vec<u8>>,
}

impl ProtocolResponse {
    pub fn extract(&self, path: &str) -> Option<String> {
        if path == "response.status" || path == "response.status_code" {
            return Some(self.status_code.to_string());
        }

        if path == "response.body" || path == "json" || path == "body" {
            return self
                .body_text
                .clone()
                .or_else(|| self.body_json.as_ref().map(|v| v.to_string()));
        }

        if let Some(header_key) = path.strip_prefix("header.") {
            return self.lookup_header(header_key);
        }

        if let Some(inner) = path
            .strip_prefix("header[")
            .and_then(|s| s.strip_suffix(']'))
        {
            let key = inner.trim_matches(|c| c == '\'' || c == '"');
            return self.lookup_header(key);
        }

        let json_path = path
            .strip_prefix("json.")
            .or_else(|| path.strip_prefix("response.body."))
            .or_else(|| path.strip_prefix("result."))
            .or_else(|| path.strip_prefix("message."))
            .or_else(|| path.strip_prefix("response."));

        if let Some(json_path) = json_path
            && let Some(json) = &self.body_json
        {
            let mut current = json;
            for segment in split_json_path(json_path) {
                if let Some(next) = current.get(&segment) {
                    current = next;
                } else if let Ok(idx) = segment.parse::<usize>() {
                    current = current.get(idx)?;
                } else {
                    return None;
                }
            }

            if let Some(s) = current.as_str() {
                return Some(s.to_string());
            } else {
                return Some(current.to_string());
            }
        }
        None
    }

    fn lookup_header(&self, key: &str) -> Option<String> {
        if let Some(v) = self.headers.get(key) {
            return Some(v.clone());
        }
        let target = key.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| k.to_ascii_lowercase() == target)
            .map(|(_, v)| v.clone())
    }
}

fn split_json_path(path: &str) -> Vec<String> {
    let mut parts = Vec::new();
    for dot_part in path.split('.') {
        let mut rest = dot_part;
        while let Some(bracket_start) = rest.find('[') {
            let prefix = &rest[..bracket_start];
            if !prefix.is_empty() {
                parts.push(prefix.to_string());
            }
            let after = &rest[bracket_start + 1..];
            if let Some(bracket_end) = after.find(']') {
                let idx_str = after[..bracket_end].trim_matches(|c| c == '\'' || c == '"');
                if !idx_str.is_empty() {
                    parts.push(idx_str.to_string());
                }
                rest = &after[bracket_end + 1..];
            } else {
                break;
            }
        }
        if !rest.is_empty() {
            parts.push(rest.to_string());
        }
    }
    parts
}

/// A trait that defines how a protocol should be executed.
#[async_trait]
pub trait ProtocolExecutor {
    /// Executes the given step and returns a ProtocolResponse.
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> Result<ProtocolResponse>;
}

/// Interpolates an HTTP `endpoint` and appends sorted, URL-encoded query `params`.
#[must_use]
pub fn build_url_with_params(
    endpoint: &str,
    params: Option<&HashMap<String, String>>,
    ctx: &VuContext,
) -> String {
    let url = ctx.interpolate(endpoint);
    let Some(param_map) = params.filter(|m| !m.is_empty()) else {
        return url;
    };

    let mut sorted_pairs: Vec<(String, String)> = param_map
        .iter()
        .map(|(k, v)| (ctx.interpolate(k), ctx.interpolate(v)))
        .collect();
    sorted_pairs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

    if let Ok(mut parsed) = reqwest::Url::parse(&url) {
        {
            let mut qp = parsed.query_pairs_mut();
            for (k, v) in &sorted_pairs {
                qp.append_pair(k, v);
            }
        }
        return parsed.to_string();
    }

    if let Ok(base) = reqwest::Url::parse("http://evento.local")
        && let Ok(mut parsed) = base.join(&url)
    {
        {
            let mut qp = parsed.query_pairs_mut();
            for (k, v) in &sorted_pairs {
                qp.append_pair(k, v);
            }
        }
        let rendered = parsed.to_string();
        let prefix = if url.starts_with('/') || url.starts_with('?') {
            "http://evento.local"
        } else {
            "http://evento.local/"
        };
        return rendered
            .strip_prefix(prefix)
            .unwrap_or(&rendered)
            .to_string();
    }

    url
}

/// HTTP/HTTPS Protocol implementation
pub struct HttpExecutor;

#[async_trait]
impl ProtocolExecutor for HttpExecutor {
    #[tracing::instrument(level = "debug", name = "evento.protocol.http", skip_all, fields(step_name = %step.name))]
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> Result<ProtocolResponse> {
        let method = step.method.as_deref().unwrap_or("GET");
        let reqwest_method = match method.to_uppercase().as_str() {
            "GET" => Method::GET,
            "POST" => Method::POST,
            "PUT" => Method::PUT,
            "DELETE" => Method::DELETE,
            "PATCH" => Method::PATCH,
            _ => Method::GET,
        };

        let endpoint_str = step.endpoint.as_deref().unwrap_or("/");
        let url = build_url_with_params(endpoint_str, step.params.as_ref(), ctx);

        let mut request = ctx.get_http_client().request(reqwest_method, &url);

        for (k, v) in crate::telemetry::current_trace_headers() {
            let already_set = step
                .headers
                .as_ref()
                .is_some_and(|hdrs| hdrs.keys().any(|hk| hk.eq_ignore_ascii_case(&k)));
            if !already_set {
                request = request.header(&k, v);
            }
        }

        if let Some(headers) = &step.headers {
            for (k, v) in headers {
                request = request.header(k, ctx.interpolate(v));
            }
        }

        if let Some(body_val) = &step.body {
            if let Some(body_str) = body_val.as_str() {
                request = request.body(ctx.interpolate(body_str));
            } else {
                // If it's a JSON object, serialize to string, interpolate, then set as body
                let mut body_str = serde_json::to_string(body_val).unwrap_or_default();
                body_str = ctx.interpolate(&body_str);
                request = request.body(body_str);
                request = request.header("Content-Type", "application/json");
            }
        }

        let start = std::time::Instant::now();

        let response = request.send().await?;
        let latency_ms = start.elapsed().as_millis() as u64;
        let status_code = response.status().as_u16();

        let mut header_map = HashMap::new();
        for (k, v) in response.headers() {
            if let Ok(val) = v.to_str() {
                header_map.insert(k.as_str().to_string(), val.to_string());
            }
        }

        let bytes = response.bytes().await?.to_vec();

        let mut body_json = None;
        let mut body_text = None;

        if let Ok(text) = String::from_utf8(bytes.clone()) {
            body_text = Some(text.clone());
            if let Ok(json) = serde_json::from_str(&text) {
                body_json = Some(json);
            }
        }

        Ok(ProtocolResponse {
            status_code,
            latency_ms,
            headers: header_map,
            body_json,
            body_text,
            body_bytes: Some(bytes),
        })
    }
}

pub struct PostgresExecutor;

#[async_trait]
impl ProtocolExecutor for PostgresExecutor {
    #[tracing::instrument(level = "debug", name = "evento.protocol.postgres", skip_all, fields(step_name = %step.name))]
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> Result<ProtocolResponse> {
        let endpoint_str = step
            .connection
            .as_deref()
            .or(step.endpoint.as_deref())
            .ok_or_else(|| {
                anyhow::anyhow!("Postgres protocol requires an endpoint or connection")
            })?;
        let url = ctx.interpolate(endpoint_str);

        // Extract query from body or query
        let query_str = step
            .query
            .as_deref()
            .or_else(|| step.body.as_ref().and_then(|v| v.as_str()))
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Postgres protocol requires a SQL query string in the 'query' or 'body' field"
                )
            })?;

        let query_str = ctx.interpolate(query_str);

        let pool = ctx.get_postgres_client(&url).await?.clone();

        use sqlx::{Column, Row};
        let start = std::time::Instant::now();
        let rows = sqlx::query(&query_str).fetch_all(&pool).await?;
        let latency_ms = start.elapsed().as_millis() as u64;

        let mut result_obj = serde_json::Map::new();
        result_obj.insert(
            "row_count".to_string(),
            serde_json::Value::Number(rows.len().into()),
        );

        let mut rows_json = Vec::new();
        for row in rows {
            let mut row_map = serde_json::Map::new();
            for col in row.columns() {
                let name = col.name();
                // Attempt to extract as different types and convert to string
                let val: Option<String> = row
                    .try_get::<String, _>(name)
                    .ok()
                    .or_else(|| row.try_get::<i32, _>(name).ok().map(|i| i.to_string()))
                    .or_else(|| row.try_get::<i64, _>(name).ok().map(|i| i.to_string()))
                    .or_else(|| row.try_get::<f64, _>(name).ok().map(|f| f.to_string()))
                    .or_else(|| row.try_get::<bool, _>(name).ok().map(|b| b.to_string()));

                if let Some(s) = val {
                    row_map.insert(name.to_string(), serde_json::Value::String(s));
                } else {
                    row_map.insert(name.to_string(), serde_json::Value::Null);
                }
            }
            rows_json.push(serde_json::Value::Object(row_map));
        }
        result_obj.insert("rows".to_string(), serde_json::Value::Array(rows_json));

        Ok(ProtocolResponse {
            status_code: 200,
            latency_ms,
            headers: HashMap::new(),
            body_json: Some(serde_json::Value::Object(result_obj)),
            body_text: None,
            body_bytes: None,
        })
    }
}

pub struct KafkaExecutor;

#[async_trait]
impl ProtocolExecutor for KafkaExecutor {
    #[tracing::instrument(level = "debug", name = "evento.protocol.kafka", skip_all, fields(step_name = %step.name))]
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> Result<ProtocolResponse> {
        let endpoint_str = step
            .connection
            .as_deref()
            .or(step.endpoint.as_deref())
            .ok_or_else(|| anyhow::anyhow!("Kafka protocol requires an endpoint (brokers)"))?;
        let url = ctx.interpolate(endpoint_str);

        let client = ctx.get_kafka_client(&url).await?;

        let topic_name = step
            .topic
            .as_deref()
            .or_else(|| {
                step.headers
                    .as_ref()
                    .and_then(|h| h.get("topic").map(String::as_str))
            })
            .ok_or_else(|| {
                anyhow::anyhow!("Kafka protocol requires a 'topic' field or 'headers.topic'")
            })?;
        let topic_name = ctx.interpolate(topic_name);

        let partition_client = client
            .partition_client(
                topic_name.clone(),
                0,
                rskafka::client::partition::UnknownTopicHandling::Retry,
            )
            .await?;

        let body_str = step
            .body
            .as_ref()
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| {
                if let Some(v) = &step.body {
                    serde_json::to_string(v).unwrap_or_default()
                } else if let Some(msg) = &step.message {
                    serde_json::to_string(msg).unwrap_or_default()
                } else {
                    String::new()
                }
            });

        let body_str = ctx.interpolate(&body_str);

        let start = std::time::Instant::now();
        use rskafka::record::Record;
        let mut kafka_headers = std::collections::BTreeMap::new();
        for (k, v) in crate::telemetry::current_trace_headers() {
            kafka_headers.insert(k, v.into_bytes());
        }
        let record = Record {
            key: None,
            value: Some(body_str.into_bytes()),
            headers: kafka_headers,
            timestamp: chrono::Utc::now(),
        };

        partition_client
            .produce(
                vec![record],
                rskafka::client::partition::Compression::NoCompression,
            )
            .await?;
        let latency_ms = start.elapsed().as_millis() as u64;

        Ok(ProtocolResponse {
            status_code: 200,
            latency_ms,
            headers: HashMap::new(),
            body_json: None,
            body_text: Some("Message produced".to_string()),
            body_bytes: None,
        })
    }
}

pub struct CassandraExecutor;

#[async_trait]
impl ProtocolExecutor for CassandraExecutor {
    #[tracing::instrument(level = "debug", name = "evento.protocol.cassandra", skip_all, fields(step_name = %step.name))]
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> Result<ProtocolResponse> {
        let endpoint_str = step
            .connection
            .as_deref()
            .or(step.endpoint.as_deref())
            .ok_or_else(|| {
                anyhow::anyhow!("Cassandra protocol requires an endpoint or connection")
            })?;
        let url = ctx.interpolate(endpoint_str);

        // Extract query from body or query
        let query_str = step
            .query
            .as_deref()
            .or_else(|| step.body.as_ref().and_then(|v| v.as_str()))
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Cassandra protocol requires a CQL query string in the 'query' or 'body' field"
                )
            })?;

        let query_str = ctx.interpolate(query_str);

        let session = ctx.get_cassandra_client(&url).await?.clone();

        let start = std::time::Instant::now();
        // Execute CQL
        let result = session.query_unpaged(query_str, &[]).await?;
        let latency_ms = start.elapsed().as_millis() as u64;

        let mut result_obj = serde_json::Map::new();
        if let Some(rows) = result.rows {
            result_obj.insert(
                "row_count".to_string(),
                serde_json::Value::Number(rows.len().into()),
            );
        } else {
            result_obj.insert("row_count".to_string(), serde_json::Value::Number(0.into()));
        }

        Ok(ProtocolResponse {
            status_code: 200,
            latency_ms,
            headers: HashMap::new(),
            body_json: Some(serde_json::Value::Object(result_obj)),
            body_text: None,
            body_bytes: None,
        })
    }
}

pub struct ScriptExecutor;

#[async_trait]
impl ProtocolExecutor for ScriptExecutor {
    #[tracing::instrument(level = "debug", name = "evento.protocol.script", skip_all, fields(step_name = %step.name))]
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> Result<ProtocolResponse> {
        let script_content = step
            .script
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("Script protocol requires 'script' field"))?;

        let mut engine = rhai::Engine::new();
        // Enforce sandbox safety limits to prevent infinite loops or memory exhaustion
        engine.set_max_operations(100_000);
        engine.set_max_call_levels(32);
        engine.set_max_string_size(1_048_576);
        engine.set_max_array_size(10_000);
        engine.set_max_map_size(10_000);

        // Convert ctx.variables to a rhai::Map
        let mut context_map = rhai::Map::new();
        for (k, v) in &ctx.variables {
            context_map.insert(k.clone().into(), rhai::Dynamic::from(v.clone()));
        }

        let mut scope = rhai::Scope::new();
        scope.push("context", context_map);

        let start = std::time::Instant::now();
        engine
            .eval_with_scope::<()>(&mut scope, script_content)
            .map_err(|e| anyhow::anyhow!("Script error: {}", e))?;
        let latency_ms = start.elapsed().as_millis() as u64;

        // Extract modified variables back to ctx
        if let Some(modified_map) = scope.get_value::<rhai::Map>("context") {
            for (k, v) in modified_map {
                ctx.set(k.to_string(), rhai_dynamic_to_context_string(&v));
            }
        }

        Ok(ProtocolResponse {
            status_code: 200,
            latency_ms,
            headers: HashMap::new(),
            body_json: None,
            body_text: Some("Script executed successfully".to_string()),
            body_bytes: None,
        })
    }
}

fn rhai_dynamic_to_context_string(val: &rhai::Dynamic) -> String {
    if val.is_string() {
        val.clone()
            .into_string()
            .unwrap_or_else(|_| val.to_string())
    } else if val.is_array() || val.is_map() {
        serde_json::to_string(&rhai_dynamic_to_json(val)).unwrap_or_else(|_| val.to_string())
    } else {
        val.to_string()
    }
}

fn rhai_dynamic_to_json(val: &rhai::Dynamic) -> serde_json::Value {
    if val.is_string() {
        serde_json::Value::String(
            val.clone()
                .into_string()
                .unwrap_or_else(|_| val.to_string()),
        )
    } else if val.is_bool() {
        serde_json::Value::Bool(val.as_bool().unwrap_or(false))
    } else if val.is_int() {
        serde_json::Value::Number(serde_json::Number::from(val.as_int().unwrap_or(0)))
    } else if val.is_float() {
        val.as_float()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null)
    } else if val.is_unit() {
        serde_json::Value::Null
    } else if val.is_array()
        && let Some(arr) = val.clone().try_cast::<rhai::Array>()
    {
        serde_json::Value::Array(arr.iter().map(rhai_dynamic_to_json).collect())
    } else if val.is_map()
        && let Some(map) = val.clone().try_cast::<rhai::Map>()
    {
        let obj = map
            .into_iter()
            .map(|(k, v)| (k.to_string(), rhai_dynamic_to_json(&v)))
            .collect();
        serde_json::Value::Object(obj)
    } else {
        serde_json::Value::String(val.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_url_with_params_absolute_relative_special_chars_and_unicode() {
        let mut ctx = VuContext::new("run-url".to_string(), 0);
        ctx.set("acct".to_string(), "00123".to_string());
        ctx.set("q".to_string(), "a&b=c #1/café-日本語".to_string());

        // Absolute URL with existing query string + special chars
        let mut params = HashMap::new();
        params.insert("accountId".to_string(), "${$acct}".to_string());
        params.insert("filter".to_string(), "${$q}".to_string());

        let abs = build_url_with_params(
            "http://127.0.0.1:8080/v1/items?existing=1",
            Some(&params),
            &ctx,
        );
        assert_eq!(
            abs,
            "http://127.0.0.1:8080/v1/items?existing=1&accountId=00123&filter=a%26b%3Dc+%231%2Fcaf%C3%A9-%E6%97%A5%E6%9C%AC%E8%AA%9E"
        );

        // Relative URL preserves leading slash and appends sorted encoded params
        let rel = build_url_with_params("/api/accounts", Some(&params), &ctx);
        assert_eq!(
            rel,
            "/api/accounts?accountId=00123&filter=a%26b%3Dc+%231%2Fcaf%C3%A9-%E6%97%A5%E6%9C%AC%E8%AA%9E"
        );

        // No params preserves interpolated endpoint verbatim
        let plain = build_url_with_params("/api/${$acct}/status?raw=1", None, &ctx);
        assert_eq!(plain, "/api/00123/status?raw=1");
    }
}
