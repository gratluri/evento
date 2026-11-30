use crate::engine::config::parse_duration;
use crate::engine::state::ContextChange;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Clone, Default, Debug)]
pub struct ProtocolClients {
    pub http: Option<reqwest::Client>,
    // Postgres pool is Clone (internally Arc)
    pub postgres: Option<sqlx::PgPool>,
    // Kafka client is Clone (internally Arc)
    pub kafka: Option<std::sync::Arc<rskafka::client::Client>>,
    // Cassandra session is Clone (internally Arc)
    pub cassandra: Option<std::sync::Arc<scylla::Session>>,
}

/// Context holds the variables extracted and manipulated by a Virtual User (VU) during a test run.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct VuContext {
    pub vu_id: u32,
    pub run_id: String,
    pub variables: HashMap<String, String>,
    #[serde(skip)]
    pub clients: ProtocolClients,
}

/// Masks sensitive keys (passwords, tokens, secrets, auth headers, cookies) as `"[REDACTED]"`.
#[must_use]
pub fn redact_map(map: &HashMap<String, String>) -> HashMap<String, String> {
    map.iter()
        .map(|(k, v)| {
            let lower = k.to_ascii_lowercase();
            if SENSITIVE_KEY_FRAGMENTS
                .iter()
                .any(|frag| lower.contains(frag))
            {
                (k.clone(), "[REDACTED]".to_string())
            } else {
                (k.clone(), v.clone())
            }
        })
        .collect()
}

/// Computes only added, modified, and removed context keys between `before` and `after`.
#[must_use]
pub fn compute_context_diff(
    before: &HashMap<String, String>,
    after: &HashMap<String, String>,
) -> HashMap<String, ContextChange> {
    let mut diff = HashMap::new();
    for (k, after_val) in after {
        match before.get(k) {
            None => {
                diff.insert(
                    k.clone(),
                    ContextChange::Added {
                        value: after_val.clone(),
                    },
                );
            }
            Some(before_val) if before_val != after_val => {
                diff.insert(
                    k.clone(),
                    ContextChange::Modified {
                        before: before_val.clone(),
                        after: after_val.clone(),
                    },
                );
            }
            _ => {}
        }
    }
    for (k, before_val) in before {
        if !after.contains_key(k) {
            diff.insert(
                k.clone(),
                ContextChange::Removed {
                    before: before_val.clone(),
                },
            );
        }
    }
    diff
}

const SENSITIVE_KEY_FRAGMENTS: &[&str] = &[
    "password",
    "secret",
    "token",
    "authorization",
    "api_key",
    "api-key",
    "cookie",
];

impl VuContext {
    pub fn new(run_id: String, vu_id: u32) -> Self {
        Self {
            vu_id,
            run_id,
            variables: HashMap::new(),
            clients: ProtocolClients::default(),
        }
    }

    /// Lazily initialize and get the HTTP client
    pub fn get_http_client(&mut self) -> &reqwest::Client {
        if self.clients.http.is_none() {
            self.clients.http = Some(
                reqwest::Client::builder()
                    .cookie_store(true) // Maintain session cookies per VU
                    .connect_timeout(std::time::Duration::from_secs(10))
                    .timeout(std::time::Duration::from_secs(30))
                    .build()
                    .unwrap_or_default(),
            );
        }
        self.clients.http.as_ref().unwrap()
    }

    pub async fn get_postgres_client(
        &mut self,
        endpoint: &str,
    ) -> Result<&sqlx::PgPool, anyhow::Error> {
        if self.clients.postgres.is_none() {
            let pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(5)
                .acquire_timeout(std::time::Duration::from_secs(5))
                .connect(endpoint)
                .await?;
            self.clients.postgres = Some(pool);
        }
        Ok(self.clients.postgres.as_ref().unwrap())
    }

    pub async fn get_kafka_client(
        &mut self,
        endpoint: &str,
    ) -> Result<std::sync::Arc<rskafka::client::Client>, anyhow::Error> {
        if self.clients.kafka.is_none() {
            let connection = rskafka::client::ClientBuilder::new(vec![endpoint.to_string()])
                .build()
                .await?;
            self.clients.kafka = Some(std::sync::Arc::new(connection));
        }
        Ok(self.clients.kafka.as_ref().unwrap().clone())
    }

    pub async fn get_cassandra_client(
        &mut self,
        endpoint: &str,
    ) -> Result<std::sync::Arc<scylla::Session>, anyhow::Error> {
        if self.clients.cassandra.is_none() {
            let session = scylla::SessionBuilder::new()
                .known_node(endpoint)
                .build()
                .await?;
            self.clients.cassandra = Some(std::sync::Arc::new(session));
        }
        Ok(self.clients.cassandra.as_ref().unwrap().clone())
    }

    /// Returns a copy of `variables` with sensitive values masked for safe persistence.
    #[must_use]
    pub fn redacted_variables(&self) -> HashMap<String, String> {
        redact_map(&self.variables)
    }

    pub fn evaluate_boolean_rule(
        &self,
        rule: &str,
        response: &crate::engine::protocol::ProtocolResponse,
    ) -> bool {
        let interpolated = self.interpolate(rule);
        let trimmed = interpolated.trim();

        // Unary existence check: "<path> exists"
        if let Some(lhs) = trimmed.strip_suffix(" exists") {
            return self.resolve_rule_lhs(lhs.trim(), response).is_some();
        }

        let Some((lhs_raw, op, rhs_raw)) = split_rule_operator(trimmed) else {
            return false;
        };

        let Some(left) = self.resolve_rule_lhs(lhs_raw.trim(), response) else {
            return false;
        };

        let right = strip_quotes(rhs_raw.trim());

        match op {
            "==" => left == right,
            "!=" => left != right,
            "contains" => left.contains(&right),
            ">" | ">=" | "<" | "<=" => {
                let left_num = parse_numeric_or_duration_ms(&left);
                let right_num = parse_numeric_or_duration_ms(&right);
                match (left_num, right_num) {
                    (Some(l), Some(r)) => match op {
                        ">" => l > r,
                        ">=" => l >= r,
                        "<" => l < r,
                        "<=" => l <= r,
                        _ => false,
                    },
                    _ => false,
                }
            }
            _ => false,
        }
    }

    fn resolve_rule_lhs(
        &self,
        left_path: &str,
        response: &crate::engine::protocol::ProtocolResponse,
    ) -> Option<String> {
        if left_path == "response.status_code" || left_path == "response.status" {
            return Some(response.status_code.to_string());
        }
        if left_path == "response.time" || left_path == "response.latency_ms" {
            return Some(response.latency_ms.to_string());
        }
        if left_path.starts_with("header.") || left_path.starts_with("header[") {
            return response.extract(left_path);
        }
        if left_path.starts_with("response.body.")
            || left_path.starts_with("json.")
            || left_path.starts_with("result.")
            || left_path.starts_with("message.")
        {
            return response.extract(left_path);
        }
        if let Some(ctx_key) = left_path
            .strip_prefix("$context.")
            .or_else(|| left_path.strip_prefix("context."))
        {
            return self.variables.get(ctx_key).cloned();
        }
        self.variables.get(left_path).cloned()
    }

    pub fn get(&self, key: &str) -> Option<&String> {
        self.variables.get(key)
    }

    pub fn set(&mut self, key: String, value: String) {
        self.variables.insert(key, value);
    }

    /// Replaces `${...}` expressions using context variables, `$context.*`, `$faker.*`, `$random.*`, and env vars.
    pub fn interpolate(&self, input: &str) -> String {
        let empty = HashMap::new();
        self.interpolate_with_extras(input, &empty)
    }

    /// Replaces `${...}` expressions using `extras` (e.g. `$request.*`, `$mock.call_count`), context, generators, and env vars.
    pub fn interpolate_with_extras(&self, input: &str, extras: &HashMap<String, String>) -> String {
        let mut out = String::with_capacity(input.len());
        let mut rest = input;

        while let Some(start_idx) = rest.find("${") {
            out.push_str(&rest[..start_idx]);
            let after_start = &rest[start_idx + 2..];
            if let Some(end_idx) = after_start.find('}') {
                let expr = after_start[..end_idx].trim();
                if let Some(val) = self.resolve_expression(expr, extras) {
                    out.push_str(&val);
                } else {
                    out.push_str("${");
                    out.push_str(&after_start[..end_idx]);
                    out.push('}');
                }
                rest = &after_start[end_idx + 1..];
            } else {
                out.push_str("${");
                rest = after_start;
            }
        }
        out.push_str(rest);
        out
    }

    fn resolve_expression(&self, expr: &str, extras: &HashMap<String, String>) -> Option<String> {
        if (expr.starts_with("$faker.") || expr.starts_with("$random."))
            && let Some(generated) = eval_generator(expr)
        {
            return Some(generated);
        }

        if let Some(val) = extras.get(expr) {
            return Some(val.clone());
        }
        if let Some(stripped) = expr.strip_prefix('$')
            && let Some(val) = extras.get(stripped)
        {
            return Some(val.clone());
        }

        if let Some(ctx_key) = expr
            .strip_prefix("$context.")
            .or_else(|| expr.strip_prefix("context."))
            && let Some(val) = self.variables.get(ctx_key)
        {
            return Some(val.clone());
        }

        if let Some(val) = self.variables.get(expr) {
            return Some(val.clone());
        }

        if let Ok(env_val) = std::env::var(expr) {
            return Some(env_val);
        }

        None
    }
}

fn eval_generator(expr: &str) -> Option<String> {
    match expr {
        "$faker.uuid()" => Some(uuid::Uuid::new_v4().to_string()),
        "$faker.username()" => Some(format!(
            "user_{}",
            (rand::random::<u32>() % 900_000) + 100_000
        )),
        "$faker.email()" => Some(format!(
            "user_{}@example.com",
            (rand::random::<u32>() % 900_000) + 100_000
        )),
        "$faker.name()" => {
            const NAMES: &[&str] = &[
                "Alex Rivera",
                "Jordan Lee",
                "Morgan Taylor",
                "Casey Kim",
                "Riley Patel",
                "Quinn Chen",
            ];
            let idx = (rand::random::<u32>() as usize) % NAMES.len();
            Some(NAMES[idx].to_string())
        }
        "$faker.iso8601()" => Some(chrono::Utc::now().to_rfc3339()),
        _ => {
            if let Some(inner) = expr
                .strip_prefix("$random.int(")
                .and_then(|s| s.strip_suffix(')'))
            {
                let mut parts = inner.split(',').map(|p| p.trim().parse::<i64>().ok());
                if let (Some(Some(min)), Some(Some(max)), None) =
                    (parts.next(), parts.next(), parts.next())
                    && max >= min
                {
                    let span = (max - min) as u64 + 1;
                    let val = min + (rand::random::<u64>() % span) as i64;
                    return Some(val.to_string());
                }
            } else if let Some(inner) = expr
                .strip_prefix("$random.decimal(")
                .and_then(|s| s.strip_suffix(')'))
            {
                let mut parts = inner.split(',').map(|p| p.trim().parse::<f64>().ok());
                if let (Some(Some(min)), Some(Some(max)), None) =
                    (parts.next(), parts.next(), parts.next())
                    && max >= min
                {
                    let val = min + rand::random::<f64>() * (max - min);
                    return Some(format!("{:.2}", val));
                }
            }
            None
        }
    }
}

fn split_rule_operator(rule: &str) -> Option<(&str, &str, &str)> {
    const OPS: &[&str] = &["==", "!=", ">=", "<=", ">", "<", " contains "];
    let bytes = rule.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0;

    while i < bytes.len() {
        let ch = bytes[i] as char;
        if ch == '\'' && !in_double {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if ch == '"' && !in_single {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double {
            let slice = &rule[i..];
            for &op in OPS {
                if slice.starts_with(op) {
                    let lhs = &rule[..i];
                    let rhs = &rule[i + op.len()..];
                    return Some((lhs, op.trim(), rhs));
                }
            }
        }
        i += 1;
    }
    None
}

fn strip_quotes(s: &str) -> String {
    if ((s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')))
        && s.len() >= 2
    {
        s[1..s.len() - 1].to_string()
    } else {
        s.to_string()
    }
}

fn parse_numeric_or_duration_ms(s: &str) -> Option<f64> {
    if let Ok(num) = s.parse::<f64>() {
        Some(num)
    } else {
        parse_duration(s).map(|d| d.as_millis() as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::protocol::ProtocolResponse;

    #[test]
    fn test_interpolation_generators_context_and_env() {
        let mut ctx = VuContext::new("run-1".to_string(), 0);
        ctx.set("orderId".to_string(), "ord-42".to_string());

        let mut extras = HashMap::new();
        extras.insert("$request.body.amount".to_string(), "99.50".to_string());
        extras.insert("$mock.call_count".to_string(), "2".to_string());

        let rendered = ctx.interpolate_with_extras(
            "id=${$context.orderId},amt=${$request.body.amount},n=${$mock.call_count},legacy=${orderId}",
            &extras,
        );
        assert_eq!(rendered, "id=ord-42,amt=99.50,n=2,legacy=ord-42");

        let uuid_str = ctx.interpolate("${$faker.uuid()}");
        assert!(uuid::Uuid::parse_str(&uuid_str).is_ok());

        let rand_int: i64 = ctx.interpolate("${$random.int(10, 20)}").parse().unwrap();
        assert!((10..=20).contains(&rand_int));
    }

    #[test]
    fn test_evaluate_boolean_rules_and_redaction() {
        let mut ctx = VuContext::new("run-1".to_string(), 0);
        ctx.set("expected".to_string(), "approved".to_string());
        ctx.set("auth_token".to_string(), "super-secret".to_string());
        ctx.set("db_password".to_string(), "pw123".to_string());

        let redacted = ctx.redacted_variables();
        assert_eq!(redacted.get("expected").unwrap(), "approved");
        assert_eq!(redacted.get("auth_token").unwrap(), "[REDACTED]");
        assert_eq!(redacted.get("db_password").unwrap(), "[REDACTED]");

        let mut headers = HashMap::new();
        headers.insert("X-Idempotency-Key".to_string(), "idem-1".to_string());
        let resp = ProtocolResponse {
            status_code: 201,
            latency_ms: 120,
            headers,
            body_json: Some(serde_json::json!({
                "status": "approved",
                "message": "order created",
                "amount": 150
            })),
            body_text: None,
            body_bytes: None,
        };

        assert!(ctx.evaluate_boolean_rule("response.status == 201", &resp));
        assert!(ctx.evaluate_boolean_rule("response.time < 500ms", &resp));
        assert!(ctx.evaluate_boolean_rule("json.status == \"${expected}\"", &resp));
        assert!(ctx.evaluate_boolean_rule("response.body.message contains \"created\"", &resp));
        assert!(ctx.evaluate_boolean_rule("json.amount >= 150", &resp));
        assert!(ctx.evaluate_boolean_rule("header['X-Idempotency-Key'] exists", &resp));
        assert!(!ctx.evaluate_boolean_rule("header['X-Missing'] exists", &resp));
    }

    #[test]
    fn test_redact_headers_and_compute_context_diff() {
        let mut hdrs = HashMap::new();
        hdrs.insert("Authorization".to_string(), "Bearer secret-abc".to_string());
        hdrs.insert("X-Api-Key".to_string(), "key-123".to_string());
        hdrs.insert("Content-Type".to_string(), "application/json".to_string());
        let redacted = redact_map(&hdrs);
        assert_eq!(redacted.get("Authorization").unwrap(), "[REDACTED]");
        assert_eq!(redacted.get("X-Api-Key").unwrap(), "[REDACTED]");
        assert_eq!(redacted.get("Content-Type").unwrap(), "application/json");

        let mut before = HashMap::new();
        before.insert("unchanged".to_string(), "same".to_string());
        before.insert("total".to_string(), "200".to_string());
        before.insert("temp".to_string(), "gone".to_string());

        let mut after = HashMap::new();
        after.insert("unchanged".to_string(), "same".to_string());
        after.insert("total".to_string(), "175".to_string());
        after.insert("orderId".to_string(), "ord-99".to_string());

        let diff = compute_context_diff(&before, &after);
        assert!(!diff.contains_key("unchanged"));
        assert_eq!(
            diff.get("orderId"),
            Some(&ContextChange::Added {
                value: "ord-99".to_string()
            })
        );
        assert_eq!(
            diff.get("total"),
            Some(&ContextChange::Modified {
                before: "200".to_string(),
                after: "175".to_string()
            })
        );
        assert_eq!(
            diff.get("temp"),
            Some(&ContextChange::Removed {
                before: "gone".to_string()
            })
        );
    }
}
