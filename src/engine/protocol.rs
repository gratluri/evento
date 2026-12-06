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
    /// Extracts a lossless typed JSON value from the response.
    #[must_use]
    pub fn extract_value(&self, path: &str) -> Option<serde_json::Value> {
        if path == "response.status" || path == "response.status_code" {
            return Some(serde_json::Value::Number(self.status_code.into()));
        }

        if path == "response.body" || path == "json" || path == "body" {
            return self
                .body_json
                .clone()
                .or_else(|| self.body_text.clone().map(serde_json::Value::String));
        }

        if let Some(header_key) = path.strip_prefix("header.") {
            return self
                .lookup_header(header_key)
                .map(serde_json::Value::String);
        }

        if let Some(inner) = path
            .strip_prefix("header[")
            .and_then(|s| s.strip_suffix(']'))
        {
            let key = inner.trim_matches(|c| c == '\'' || c == '"');
            return self.lookup_header(key).map(serde_json::Value::String);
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
            return Some(current.clone());
        }
        None
    }

    pub fn extract(&self, path: &str) -> Option<String> {
        self.extract_value(path).map(|val| match val {
            serde_json::Value::String(s) => s,
            other => other.to_string(),
        })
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

        let has_content_type = step
            .headers
            .as_ref()
            .is_some_and(|hdrs| hdrs.keys().any(|k| k.eq_ignore_ascii_case("content-type")));

        if let Some(headers) = &step.headers {
            for (k, v) in headers {
                request = request.header(k, ctx.interpolate(v));
            }
        }

        if let Some(body_val) = &step.body {
            if let Some(body_str) = body_val.as_str() {
                request = request.body(ctx.interpolate(body_str));
            } else {
                let raw_json = serde_json::to_value(body_val).unwrap_or_default();
                let interpolated = ctx.interpolate_json_value(&raw_json, &HashMap::new());
                let body_str = serde_json::to_string(&interpolated).unwrap_or_default();
                request = request.body(body_str);
                if !has_content_type {
                    request = request.header("Content-Type", "application/json");
                }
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

        let body_str = if let Some(v) = &step.body {
            if let Some(s) = v.as_str() {
                ctx.interpolate(s)
            } else {
                let raw_json = serde_json::to_value(v).unwrap_or_default();
                let interpolated = ctx.interpolate_json_value(&raw_json, &HashMap::new());
                serde_json::to_string(&interpolated).unwrap_or_default()
            }
        } else if let Some(msg) = &step.message {
            if let Some(s) = msg.as_str() {
                ctx.interpolate(s)
            } else {
                let raw_json = serde_json::to_value(msg).unwrap_or_default();
                let interpolated = ctx.interpolate_json_value(&raw_json, &HashMap::new());
                serde_json::to_string(&interpolated).unwrap_or_default()
            }
        } else {
            String::new()
        };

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
        register_rhai_type_helpers(&mut engine);

        let ds_for_rows = ctx.data_sources.clone();
        engine.register_fn(
            "data_source_rows",
            move |name: &str| -> std::result::Result<rhai::Array, Box<rhai::EvalAltResult>> {
                let ds = ds_for_rows.as_ref().ok_or_else(|| {
                    format!("data_source_rows('{}'): no data_sources are loaded", name)
                })?;
                let rows = ds
                    .all_rows(name)
                    .map_err(|e| format!("data_source_rows('{}'): {}", name, e))?;
                Ok(rows
                    .into_iter()
                    .map(|row| json_to_rhai_dynamic(&serde_json::Value::Object(row)))
                    .collect())
            },
        );

        let ds_for_len = ctx.data_sources.clone();
        engine.register_fn(
            "data_source_len",
            move |name: &str| -> std::result::Result<i64, Box<rhai::EvalAltResult>> {
                let ds = ds_for_len.as_ref().ok_or_else(|| {
                    format!("data_source_len('{}'): no data_sources are loaded", name)
                })?;
                let len = ds
                    .row_count(name)
                    .map_err(|e| format!("data_source_len('{}'): {}", name, e))?;
                Ok(len as i64)
            },
        );

        let initial_vars = ctx.variables.clone();
        let mut initial_typed: HashMap<String, serde_json::Value> =
            HashMap::with_capacity(initial_vars.len().max(ctx.typed_values.len()));

        // Convert ctx.variables to backward-compatible string map, and ctx.typed_values to `typed`
        let mut context_map = rhai::Map::new();
        for (k, v) in &ctx.variables {
            context_map.insert(k.clone().into(), rhai::Dynamic::from(v.clone()));
            if !ctx.typed_values.contains_key(k) {
                initial_typed.insert(k.clone(), serde_json::Value::String(v.clone()));
            }
        }

        let mut typed_map = rhai::Map::new();
        for (k, v) in &ctx.variables {
            typed_map.insert(k.clone().into(), rhai::Dynamic::from(v.clone()));
        }
        for (k, v) in &ctx.typed_values {
            initial_typed.insert(k.clone(), v.clone());
            typed_map.insert(k.clone().into(), json_to_rhai_dynamic(v));
        }

        let mut scope = rhai::Scope::new();
        scope.push("context", context_map);
        scope.push("typed", typed_map);

        let start = std::time::Instant::now();
        engine
            .eval_with_scope::<()>(&mut scope, script_content)
            .map_err(|e| anyhow::anyhow!("Script error: {}", e))?;
        let latency_ms = start.elapsed().as_millis() as u64;

        // Sync modified/new entries from `context` (preserving untouched typed entries)
        if let Some(modified_map) = scope.get_value::<rhai::Map>("context") {
            for (k, v) in modified_map {
                let key = k.to_string();
                let prev = initial_vars.get(&key);
                let changed = match prev {
                    None => true,
                    Some(prev_str) => !v.is_string() || v.to_string() != *prev_str,
                };
                if changed {
                    ctx.set_typed(key, rhai_dynamic_to_json(&v));
                }
            }
        }

        // Sync modified/new entries from `typed`
        if let Some(modified_typed) = scope.get_value::<rhai::Map>("typed") {
            for (k, v) in modified_typed {
                let key = k.to_string();
                let new_json = rhai_dynamic_to_json(&v);
                if initial_typed.get(&key) != Some(&new_json) {
                    ctx.set_typed(key, new_json);
                }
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

fn register_rhai_type_helpers(engine: &mut rhai::Engine) {
    engine.register_fn(
        "as_int",
        |v: rhai::Dynamic| -> std::result::Result<i64, Box<rhai::EvalAltResult>> {
            if v.is_int() {
                return Ok(v.as_int().unwrap_or(0));
            }
            if v.is_float() {
                let f = v.as_float().unwrap_or(0.0);
                if f.is_finite() {
                    return Ok(f.trunc() as i64);
                }
                return Err("as_int: non-finite float".into());
            }
            if v.is_bool() {
                return Ok(i64::from(v.as_bool().unwrap_or(false)));
            }
            if v.is_string() {
                let s = v.into_string().unwrap_or_default();
                return s
                    .trim()
                    .parse::<i64>()
                    .map_err(|_| format!("as_int: cannot parse '{}' as integer", s).into());
            }
            Err(format!("as_int: unsupported type '{}'", v.type_name()).into())
        },
    );

    engine.register_fn(
        "as_float",
        |v: rhai::Dynamic| -> std::result::Result<f64, Box<rhai::EvalAltResult>> {
            if v.is_float() {
                let f = v.as_float().unwrap_or(0.0);
                if f.is_finite() {
                    return Ok(f);
                }
                return Err("as_float: non-finite float".into());
            }
            if v.is_int() {
                return Ok(v.as_int().unwrap_or(0) as f64);
            }
            if v.is_bool() {
                return Ok(if v.as_bool().unwrap_or(false) {
                    1.0
                } else {
                    0.0
                });
            }
            if v.is_string() {
                let s = v.into_string().unwrap_or_default();
                let f = s
                    .trim()
                    .parse::<f64>()
                    .map_err(|_| format!("as_float: cannot parse '{}' as float", s))?;
                if !f.is_finite() {
                    return Err(format!("as_float: non-finite value '{}'", s).into());
                }
                return Ok(f);
            }
            Err(format!("as_float: unsupported type '{}'", v.type_name()).into())
        },
    );

    engine.register_fn(
        "as_bool",
        |v: rhai::Dynamic| -> std::result::Result<bool, Box<rhai::EvalAltResult>> {
            if v.is_bool() {
                return Ok(v.as_bool().unwrap_or(false));
            }
            if v.is_int() {
                return Ok(v.as_int().unwrap_or(0) != 0);
            }
            if v.is_float() {
                return Ok(v.as_float().unwrap_or(0.0) != 0.0);
            }
            if v.is_string() {
                let s = v.into_string().unwrap_or_default();
                return match s.trim().to_ascii_lowercase().as_str() {
                    "true" | "1" => Ok(true),
                    "false" | "0" => Ok(false),
                    other => Err(format!("as_bool: cannot parse '{}' as boolean", other).into()),
                };
            }
            Err(format!("as_bool: unsupported type '{}'", v.type_name()).into())
        },
    );

    engine.register_fn("as_str", |v: rhai::Dynamic| -> String {
        if v.is_string() {
            v.into_string().unwrap_or_default()
        } else if v.is_array() || v.is_map() {
            serde_json::to_string(&rhai_dynamic_to_json(&v)).unwrap_or_default()
        } else if v.is_unit() {
            String::new()
        } else {
            v.to_string()
        }
    });

    engine.register_fn(
        "as_json",
        |v: rhai::Dynamic| -> std::result::Result<rhai::Dynamic, Box<rhai::EvalAltResult>> {
            if v.is_string() {
                let s = v.into_string().unwrap_or_default();
                let parsed: serde_json::Value = serde_json::from_str(&s)
                    .map_err(|e| format!("as_json: invalid JSON string ({e})"))?;
                return Ok(json_to_rhai_dynamic(&parsed));
            }
            Ok(v)
        },
    );

    // Idempotent overloads alongside Rhai's built-in string parse_int / parse_float
    engine.register_fn("parse_int", |v: i64| v);
    engine.register_fn("parse_float", |v: f64| v);
    engine.register_fn("parse_float", |v: i64| v as f64);
}

fn json_to_rhai_dynamic(val: &serde_json::Value) -> rhai::Dynamic {
    match val {
        serde_json::Value::Null => rhai::Dynamic::UNIT,
        serde_json::Value::Bool(b) => rhai::Dynamic::from(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                rhai::Dynamic::from(i)
            } else if let Some(u) = n.as_u64() {
                i64::try_from(u)
                    .map(rhai::Dynamic::from)
                    .unwrap_or_else(|_| rhai::Dynamic::from(u as f64))
            } else {
                rhai::Dynamic::from(n.as_f64().unwrap_or(0.0))
            }
        }
        serde_json::Value::String(s) => rhai::Dynamic::from(s.clone()),
        serde_json::Value::Array(arr) => {
            let rhai_arr: rhai::Array = arr.iter().map(json_to_rhai_dynamic).collect();
            rhai::Dynamic::from(rhai_arr)
        }
        serde_json::Value::Object(obj) => {
            let mut map = rhai::Map::new();
            for (k, v) in obj {
                map.insert(k.clone().into(), json_to_rhai_dynamic(v));
            }
            rhai::Dynamic::from(map)
        }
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

    #[tokio::test]
    async fn test_script_executor_typed_map_and_helpers_preserve_native_types() {
        let mut ctx = VuContext::new("run-rhai-typed".to_string(), 0);
        ctx.set_typed("responseStatus".to_string(), serde_json::json!(200));
        ctx.set_typed("amount".to_string(), serde_json::json!(1000.01));
        ctx.set_typed("flag".to_string(), serde_json::json!(true));
        ctx.set_typed("zero_id".to_string(), serde_json::json!("00123"));
        ctx.set(
            "raw_payload".to_string(),
            r#"{"nested":{"qty":3},"code":"007"}"#.to_string(),
        );

        let step = Step {
            name: "check_helpers".to_string(),
            description: None,
            protocol: Some("script".to_string()),
            endpoint: None,
            method: None,
            headers: None,
            params: None,
            body: None,
            expected_status: None,
            fail_on_http_error: None,
            topic: None,
            message: None,
            mode: None,
            expect: None,
            within: None,
            service: None,
            metadata: None,
            proto: None,
            proto_includes: None,
            descriptor_set: None,
            tls: None,
            ldap: None,
            connection: None,
            query: None,
            r#async: None,
            validate: None,
            on_success: None,
            on_failure: None,
            parallel: None,
            loop_config: None,
            do_steps: None,
            wait_for: None,
            timeout: None,
            on_timeout: None,
            retry: None,
            extract: None,
            track_metric: None,
            script: Some(
                r#"
                if context.responseStatus != "200" { throw "context string mismatch"; }
                if typed.responseStatus != 200 { throw "typed int mismatch"; }
                if as_int(context.responseStatus) != 200 { throw "as_int mismatch"; }
                if as_float(typed.amount) < 1000.0 { throw "as_float mismatch"; }
                if !as_bool(typed.flag) || !as_bool("true") { throw "as_bool mismatch"; }
                if as_str(typed.zero_id) != "00123" { throw "as_str leading zero lost"; }
                let parsed = as_json(context.raw_payload);
                if parsed.nested.qty != 3 || parsed.code != "007" { throw "as_json mismatch"; }
                typed.computed_total = typed.amount + 10.0;
                typed.computed_int = parse_int(typed.responseStatus) + 1;
                "#
                .to_string(),
            ),
            runtime: None,
            transform: None,
            use_module: None,
            with: None,
            outputs_to: None,
            mock: None,
            delay: None,
            poll: None,
        };

        let resp = ScriptExecutor.execute(&step, &mut ctx).await.unwrap();
        assert_eq!(resp.status_code, 200);
        // Untouched typed values must keep their native JSON representation
        assert_eq!(
            ctx.get_typed("responseStatus"),
            Some(&serde_json::json!(200))
        );
        assert_eq!(ctx.get_typed("zero_id"), Some(&serde_json::json!("00123")));
        assert_eq!(
            ctx.get_typed("computed_total"),
            Some(&serde_json::json!(1010.01))
        );
        assert_eq!(ctx.get_typed("computed_int"), Some(&serde_json::json!(201)));
    }
}
