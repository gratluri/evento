//! Runtime loaders and per-iteration variable seeders for eDSL `data_sources`.

use crate::dsl::dsl_parser::DataSource;
use crate::engine::context::{VuContext, eval_generator};
use anyhow::{Context, Result, anyhow, bail};
use rand::RngExt as _;
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// Single sampled record from a tabular, JSON, database, or generated data source.
pub type DataRow = Map<String, Value>;

/// Sampling strategy used when drawing rows across VUs and iterations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SamplingMode {
    Sequential,
    Random,
    Shuffle,
}

impl SamplingMode {
    /// Parses a sampling strategy name (`sequential`, `random`, or `shuffle`).
    pub fn parse(raw: Option<&str>) -> Result<Self> {
        match raw.map(str::trim).filter(|s| !s.is_empty()) {
            None | Some("sequential") => Ok(Self::Sequential),
            Some("random") => Ok(Self::Random),
            Some("shuffle") => Ok(Self::Shuffle),
            Some(other) => bail!(
                "Invalid data_source sampling '{}': expected one of 'sequential', 'random', or 'shuffle'",
                other
            ),
        }
    }
}

/// Validates static `data_sources` configuration during compilation.
pub fn validate_data_sources(defs: &[DataSource]) -> Result<()> {
    let mut declared_names = HashSet::new();

    for ds in defs {
        let name = ds.name.trim();
        if name.is_empty() {
            bail!("Data source 'name' must not be empty");
        }
        if !declared_names.insert(name.to_string()) {
            bail!("Duplicate data_source name '{}'", name);
        }
        SamplingMode::parse(ds.sampling.as_deref())?;

        match (ds.source.as_deref(), ds.generator.as_deref()) {
            (Some(_), Some(_)) => {
                bail!(
                    "Data source '{}' cannot specify both 'source' and 'generator'",
                    name
                );
            }
            (None, None) => {
                bail!(
                    "Data source '{}' must specify either 'source' or 'generator'",
                    name
                );
            }
            (Some(src_kind), None) => match src_kind.trim().to_ascii_lowercase().as_str() {
                "csv" | "json" => {
                    if ds.path.as_deref().map(str::trim).unwrap_or("").is_empty() {
                        bail!(
                            "Data source '{}' (source: {}) requires 'path'",
                            name,
                            src_kind
                        );
                    }
                }
                "database" => {
                    if ds
                        .connection
                        .as_deref()
                        .map(str::trim)
                        .unwrap_or("")
                        .is_empty()
                    {
                        bail!(
                            "Data source '{}' (source: database) requires 'connection'",
                            name
                        );
                    }
                    if ds.query.as_deref().map(str::trim).unwrap_or("").is_empty() {
                        bail!("Data source '{}' (source: database) requires 'query'", name);
                    }
                }
                other => {
                    bail!(
                        "Unsupported data_source '{}' source type '{}': expected 'csv', 'json', or 'database'",
                        name,
                        other
                    );
                }
            },
            (None, Some(gen_kind)) => {
                if !gen_kind.trim().eq_ignore_ascii_case("faker") {
                    bail!(
                        "Unsupported data_source '{}' generator '{}': expected 'faker'",
                        name,
                        gen_kind
                    );
                }
                let Some(fields) = &ds.fields else {
                    bail!("Faker data_source '{}' requires non-empty 'fields'", name);
                };
                if fields.is_empty() {
                    bail!("Faker data_source '{}' requires non-empty 'fields'", name);
                }
                for (field_name, spec) in fields {
                    if let Some((src_ref, col_ref)) = parse_from_source_spec(spec) {
                        if !declared_names.contains(src_ref) || src_ref == name {
                            bail!(
                                "Faker data_source '{}' field '{}' references unknown or undeclared prior source '{}' in '{}'",
                                name,
                                field_name,
                                src_ref,
                                spec
                            );
                        }
                        if col_ref.is_empty() {
                            bail!(
                                "Faker data_source '{}' field '{}' has empty column reference in '{}'",
                                name,
                                field_name,
                                spec
                            );
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

/// Loaded collection of eDSL data sources ready for concurrent per-iteration VU seeding.
#[derive(Debug)]
pub struct DataSourceRegistry {
    sources: Vec<(String, DataSourceKind)>,
    strict_variables: bool,
}

#[derive(Debug)]
enum DataSourceKind {
    Tabular(LoadedTabularSource),
    Faker(FakerSource),
}

#[derive(Debug)]
struct ShuffleDeck {
    order: Vec<usize>,
    pos: usize,
}

impl ShuffleDeck {
    fn new(len: usize) -> Self {
        let mut order: Vec<usize> = (0..len).collect();
        shuffle_indices(&mut order);
        Self { order, pos: 0 }
    }

    fn next_index(&mut self) -> usize {
        if self.pos >= self.order.len() {
            shuffle_indices(&mut self.order);
            self.pos = 0;
        }
        let idx = self.order[self.pos];
        self.pos += 1;
        idx
    }
}

fn shuffle_indices(indices: &mut [usize]) {
    let mut rng = rand::rng();
    for i in (1..indices.len()).rev() {
        let j = rng.random_range(0..=i);
        indices.swap(i, j);
    }
}

#[derive(Debug)]
struct LoadedTabularSource {
    rows: Vec<DataRow>,
    sampling: SamplingMode,
    seq_cursor: AtomicUsize,
    shuffle_deck: Mutex<ShuffleDeck>,
}

impl LoadedTabularSource {
    fn new(rows: Vec<DataRow>, sampling: SamplingMode) -> Self {
        let len = rows.len();
        Self {
            rows,
            sampling,
            seq_cursor: AtomicUsize::new(0),
            shuffle_deck: Mutex::new(ShuffleDeck::new(len)),
        }
    }

    fn next_row(&self) -> DataRow {
        let len = self.rows.len();
        let idx = match self.sampling {
            SamplingMode::Sequential => self.seq_cursor.fetch_add(1, Ordering::Relaxed) % len,
            SamplingMode::Random => rand::rng().random_range(0..len),
            SamplingMode::Shuffle => {
                let mut deck = self.shuffle_deck.lock().unwrap_or_else(|e| e.into_inner());
                deck.next_index()
            }
        };
        self.rows[idx].clone()
    }
}

#[derive(Debug)]
struct FakerSource {
    fields: Vec<(String, String)>,
}

impl FakerSource {
    fn new(fields_map: &HashMap<String, String>) -> Self {
        let mut fields: Vec<(String, String)> = fields_map
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        fields.sort_by(|a, b| a.0.cmp(&b.0));
        Self { fields }
    }

    fn next_row(
        &self,
        source_name: &str,
        sampled: &HashMap<String, DataRow>,
        ctx: &VuContext,
        strict_variables: bool,
    ) -> Result<DataRow> {
        let mut row = DataRow::new();
        for (field, spec) in &self.fields {
            let val =
                evaluate_faker_field(source_name, field, spec, sampled, ctx, strict_variables)?;
            row.insert(field.clone(), val);
        }
        Ok(row)
    }
}

fn interpolate_data_source_config_field(
    ctx: &VuContext,
    source_name: &str,
    field_name: &str,
    raw: &str,
    strict_variables: bool,
) -> Result<String> {
    if strict_variables {
        ctx.try_interpolate(raw).map_err(|e| {
            anyhow!(
                "Unresolved variable(s) in strict mode: data_sources.{}.{} ({})",
                source_name,
                field_name,
                e
            )
        })
    } else {
        Ok(ctx.interpolate(raw))
    }
}

impl DataSourceRegistry {
    /// Loads and validates all configured `data_sources` before spawning VUs (non-strict interpolation).
    pub async fn load_all(defs: &[DataSource]) -> Result<Self> {
        Self::load_all_with_strict(defs, false).await
    }

    /// Loads and validates all configured `data_sources` before spawning VUs, optionally enforcing strict variables.
    pub async fn load_all_with_strict(defs: &[DataSource], strict_variables: bool) -> Result<Self> {
        Self::load_all_with_options(defs, strict_variables, "default", None).await
    }

    /// Loads and validates all configured `data_sources`, resolving named Postgres connection profiles when `pool_manager` is supplied.
    pub async fn load_all_with_options(
        defs: &[DataSource],
        strict_variables: bool,
        env: &str,
        pool_manager: Option<&crate::engine::pool::PoolManager>,
    ) -> Result<Self> {
        let empty = HashMap::new();
        Self::load_all_with_artifacts(defs, strict_variables, env, pool_manager, &empty).await
    }

    /// Loads and validates `data_sources`, preferring in-memory `artifacts` (`ds:<name>` or path) over local disk.
    pub async fn load_all_with_artifacts(
        defs: &[DataSource],
        strict_variables: bool,
        env: &str,
        pool_manager: Option<&crate::engine::pool::PoolManager>,
        artifacts: &HashMap<String, Vec<u8>>,
    ) -> Result<Self> {
        validate_data_sources(defs)?;
        let env_ctx = VuContext::new("data-source-loader".to_string(), 0);
        let mut sources = Vec::with_capacity(defs.len());

        for ds in defs {
            let name = ds.name.trim().to_string();
            let sampling = SamplingMode::parse(ds.sampling.as_deref())?;

            if let Some(src_kind) = ds.source.as_deref() {
                let rows = match src_kind.trim().to_ascii_lowercase().as_str() {
                    "csv" => {
                        let raw_path = ds.path.as_deref().unwrap_or("");
                        let artifact_key = format!("ds:{name}");
                        let content = if let Some(bytes) = artifacts
                            .get(&artifact_key)
                            .or_else(|| artifacts.get(raw_path))
                        {
                            String::from_utf8(bytes.clone()).with_context(|| {
                                format!("Data source '{}' artifact is not valid UTF-8", name)
                            })?
                        } else {
                            let path = interpolate_data_source_config_field(
                                &env_ctx,
                                &name,
                                "path",
                                raw_path,
                                strict_variables,
                            )?;
                            if let Some(bytes) = artifacts.get(&path) {
                                String::from_utf8(bytes.clone()).with_context(|| {
                                    format!("Data source '{}' artifact is not valid UTF-8", name)
                                })?
                            } else {
                                std::fs::read_to_string(&path).with_context(|| {
                                    format!(
                                        "Failed to read CSV data_source '{}' at '{}'",
                                        name, path
                                    )
                                })?
                            }
                        };
                        parse_csv_rows(&content)
                            .with_context(|| format!("Invalid CSV in data_source '{}'", name))?
                    }
                    "json" => {
                        let raw_path = ds.path.as_deref().unwrap_or("");
                        let artifact_key = format!("ds:{name}");
                        let content = if let Some(bytes) = artifacts
                            .get(&artifact_key)
                            .or_else(|| artifacts.get(raw_path))
                        {
                            String::from_utf8(bytes.clone()).with_context(|| {
                                format!("Data source '{}' artifact is not valid UTF-8", name)
                            })?
                        } else {
                            let path = interpolate_data_source_config_field(
                                &env_ctx,
                                &name,
                                "path",
                                raw_path,
                                strict_variables,
                            )?;
                            if let Some(bytes) = artifacts.get(&path) {
                                String::from_utf8(bytes.clone()).with_context(|| {
                                    format!("Data source '{}' artifact is not valid UTF-8", name)
                                })?
                            } else {
                                std::fs::read_to_string(&path).with_context(|| {
                                    format!(
                                        "Failed to read JSON data_source '{}' at '{}'",
                                        name, path
                                    )
                                })?
                            }
                        };
                        parse_json_rows(&content)
                            .with_context(|| format!("Invalid JSON in data_source '{}'", name))?
                    }
                    "database" => {
                        let raw_conn = ds.connection.as_deref().unwrap_or("");
                        let raw_query = ds.query.as_deref().unwrap_or("");
                        let conn = interpolate_data_source_config_field(
                            &env_ctx,
                            &name,
                            "connection",
                            raw_conn,
                            strict_variables,
                        )?;
                        let query = interpolate_data_source_config_field(
                            &env_ctx,
                            &name,
                            "query",
                            raw_query,
                            strict_variables,
                        )?;
                        load_postgres_rows(&conn, &query, env, pool_manager)
                            .await
                            .with_context(|| {
                                format!("Failed to load database data_source '{}'", name)
                            })?
                    }
                    other => bail!("Unsupported source '{}' on data_source '{}'", other, name),
                };
                sources.push((
                    name,
                    DataSourceKind::Tabular(LoadedTabularSource::new(rows, sampling)),
                ));
            } else if ds.generator.is_some() {
                let fields = ds
                    .fields
                    .as_ref()
                    .ok_or_else(|| anyhow!("Faker data_source '{}' missing fields", name))?;
                sources.push((name, DataSourceKind::Faker(FakerSource::new(fields))));
            }
        }

        Ok(Self {
            sources,
            strict_variables,
        })
    }

    /// Returns true if no data sources are configured.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.sources.is_empty()
    }

    /// Returns all loaded rows for a tabular data source (`csv`, `json`, or `database`).
    pub fn all_rows(&self, source_name: &str) -> Result<Vec<DataRow>> {
        for (name, kind) in &self.sources {
            if name == source_name {
                return match kind {
                    DataSourceKind::Tabular(tab) => Ok(tab.rows.clone()),
                    DataSourceKind::Faker(_) => Err(anyhow!(
                        "Data source '{}' is a dynamic faker generator and does not have a static row list",
                        source_name
                    )),
                };
            }
        }
        Err(anyhow!("Unknown data_source '{}'", source_name))
    }

    /// Returns the number of loaded rows for a tabular data source (`csv`, `json`, or `database`).
    pub fn row_count(&self, source_name: &str) -> Result<usize> {
        for (name, kind) in &self.sources {
            if name == source_name {
                return match kind {
                    DataSourceKind::Tabular(tab) => Ok(tab.rows.len()),
                    DataSourceKind::Faker(_) => Err(anyhow!(
                        "Data source '{}' is a dynamic faker generator and does not have a static row list",
                        source_name
                    )),
                };
            }
        }
        Err(anyhow!("Unknown data_source '{}'", source_name))
    }

    /// Draws one row from each source in order and seeds namespaced variables into `ctx`.
    pub fn seed_context(&self, ctx: &mut VuContext) -> Result<()> {
        let mut sampled: HashMap<String, DataRow> = HashMap::with_capacity(self.sources.len());

        for (name, kind) in &self.sources {
            let row = match kind {
                DataSourceKind::Tabular(tab) => tab.next_row(),
                DataSourceKind::Faker(faker) => {
                    faker.next_row(name, &sampled, ctx, self.strict_variables)?
                }
            };

            ctx.set_typed(name.clone(), Value::Object(row.clone()));
            for (col, val) in &row {
                ctx.set_typed(format!("{name}.{col}"), val.clone());
            }
            sampled.insert(name.clone(), row);
        }

        Ok(())
    }
}

fn parse_from_source_spec(spec: &str) -> Option<(&str, &str)> {
    let trimmed = spec.trim();
    let inner = trimmed
        .strip_prefix("from_source(")
        .and_then(|s| s.strip_suffix(')'))?
        .trim();
    inner
        .split_once('.')
        .map(|(src, col)| (src.trim(), col.trim()))
}

fn traverse_row_path<'a>(row: &'a DataRow, path: &str) -> Option<&'a Value> {
    let mut parts = path.split('.');
    let first = parts.next()?;
    let mut current = row.get(first)?;
    for part in parts {
        current = current.get(part)?;
    }
    Some(current)
}

fn evaluate_faker_field(
    source_name: &str,
    field_name: &str,
    spec: &str,
    sampled: &HashMap<String, DataRow>,
    ctx: &VuContext,
    strict_variables: bool,
) -> Result<Value> {
    let trimmed = spec.trim();

    if let Some((ref_src, ref_col)) = parse_from_source_spec(trimmed) {
        let row = sampled.get(ref_src).ok_or_else(|| {
            anyhow!(
                "Faker source '{}' field '{}' could not find prior sampled source '{}'",
                source_name,
                field_name,
                ref_src
            )
        })?;
        let val = traverse_row_path(row, ref_col).ok_or_else(|| {
            anyhow!(
                "Faker source '{}' field '{}' could not find column '{}.{}'",
                source_name,
                field_name,
                ref_src,
                ref_col
            )
        })?;
        return Ok(val.clone());
    }

    if (trimmed.starts_with("${") && trimmed.ends_with('}'))
        || trimmed.starts_with("$faker.")
        || trimmed.starts_with("$random.")
    {
        let expr = trimmed
            .strip_prefix("${")
            .and_then(|s| s.strip_suffix('}'))
            .map(str::trim)
            .unwrap_or(trimmed);
        if let Some(generated) = eval_generator(expr) {
            return Ok(Value::String(generated));
        }
    }

    let shorthand = match trimmed {
        "uuid" | "uuid()" => Some("$faker.uuid()".to_string()),
        "username" | "username()" => Some("$faker.username()".to_string()),
        "email" | "email()" => Some("$faker.email()".to_string()),
        "name" | "name()" => Some("$faker.name()".to_string()),
        "iso8601" | "iso8601()" => Some("$faker.iso8601()".to_string()),
        _ if trimmed.starts_with("int(") && trimmed.ends_with(')') => {
            Some(format!("$random.{trimmed}"))
        }
        _ if trimmed.starts_with("decimal(") && trimmed.ends_with(')') => {
            Some(format!("$random.{trimmed}"))
        }
        _ => None,
    };

    if let Some(expr) = shorthand
        && let Some(generated) = eval_generator(&expr)
    {
        if trimmed.starts_with("int(")
            && let Ok(n) = generated.parse::<i64>()
        {
            return Ok(Value::Number(n.into()));
        }
        if trimmed.starts_with("decimal(")
            && let Ok(f) = generated.parse::<f64>()
            && let Some(num) = serde_json::Number::from_f64(f)
        {
            return Ok(Value::Number(num));
        }
        return Ok(Value::String(generated));
    }

    if trimmed.contains("${") || trimmed.contains("$${") {
        if strict_variables {
            let resolved = ctx.try_interpolate(trimmed).map_err(|e| {
                anyhow!(
                    "Unresolved variable(s) in strict mode: data_sources.{}.fields.{} ({})",
                    source_name,
                    field_name,
                    e
                )
            })?;
            return Ok(Value::String(resolved));
        }
        return Ok(Value::String(ctx.interpolate(trimmed)));
    }

    Ok(Value::String(trimmed.to_string()))
}

/// Parses RFC-4180 CSV content into header-keyed JSON rows (preserving strings verbatim).
pub fn parse_csv_rows(content: &str) -> Result<Vec<DataRow>> {
    let cleaned = content.strip_prefix('\u{feff}').unwrap_or(content);
    let records = parse_csv_records(cleaned)?;
    let mut non_empty_records = records
        .into_iter()
        .filter(|rec| !(rec.len() == 1 && rec[0].trim().is_empty()));

    let headers = non_empty_records
        .next()
        .ok_or_else(|| anyhow!("CSV content is empty"))?;

    let mut clean_headers = Vec::with_capacity(headers.len());
    let mut seen = HashSet::new();
    for raw_header in headers {
        let h = raw_header.trim().to_string();
        if h.is_empty() {
            bail!("CSV header contains an empty column name");
        }
        if !seen.insert(h.clone()) {
            bail!("CSV header contains duplicate column name '{}'", h);
        }
        clean_headers.push(h);
    }

    let mut rows = Vec::new();
    for (row_idx, record) in non_empty_records.enumerate() {
        if record.len() > clean_headers.len() {
            bail!(
                "CSV data row {} has {} columns, expected at most {}",
                row_idx + 1,
                record.len(),
                clean_headers.len()
            );
        }
        let mut map = DataRow::new();
        for (col_idx, header) in clean_headers.iter().enumerate() {
            let cell = record.get(col_idx).cloned().unwrap_or_default();
            map.insert(header.clone(), Value::String(cell));
        }
        rows.push(map);
    }

    if rows.is_empty() {
        bail!("CSV data source contains no data rows");
    }

    Ok(rows)
}

fn parse_csv_records(input: &str) -> Result<Vec<Vec<String>>> {
    let mut records = Vec::new();
    let mut current_row = Vec::new();
    let mut current_field = String::new();
    let mut in_quotes = false;
    let mut field_started_quoted = false;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        if in_quotes {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    current_field.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                current_field.push(ch);
            }
            continue;
        }

        match ch {
            '"' if current_field.is_empty() && !field_started_quoted => {
                in_quotes = true;
                field_started_quoted = true;
            }
            ',' => {
                current_row.push(std::mem::take(&mut current_field));
                field_started_quoted = false;
            }
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                current_row.push(std::mem::take(&mut current_field));
                records.push(std::mem::take(&mut current_row));
                field_started_quoted = false;
            }
            '\n' => {
                current_row.push(std::mem::take(&mut current_field));
                records.push(std::mem::take(&mut current_row));
                field_started_quoted = false;
            }
            other => {
                current_field.push(other);
            }
        }
    }

    if in_quotes {
        bail!("Unterminated quoted field in CSV content");
    }

    if !current_field.is_empty() || !current_row.is_empty() {
        current_row.push(current_field);
        records.push(current_row);
    }

    Ok(records)
}

/// Parses JSON (array of objects, single object, or NDJSON) into data rows.
pub fn parse_json_rows(content: &str) -> Result<Vec<DataRow>> {
    let trimmed = content.trim();
    if trimmed.is_empty() {
        bail!("JSON data source is empty");
    }

    match serde_json::from_str::<Value>(trimmed) {
        Ok(Value::Array(items)) => {
            if items.is_empty() {
                bail!("JSON array data source is empty");
            }
            let mut rows = Vec::with_capacity(items.len());
            for (idx, item) in items.into_iter().enumerate() {
                match item {
                    Value::Object(map) => rows.push(map),
                    other => bail!(
                        "JSON data source element {} must be an object, got {}",
                        idx,
                        other
                    ),
                }
            }
            Ok(rows)
        }
        Ok(Value::Object(map)) => Ok(vec![map]),
        Ok(_) => bail!("JSON data source must be a JSON object or array of objects"),
        Err(array_or_obj_err) => {
            // Fall back to newline-delimited JSON objects (NDJSON)
            let mut rows = Vec::new();
            for (line_idx, line) in trimmed.lines().enumerate() {
                let line_trimmed = line.trim();
                if line_trimmed.is_empty() {
                    continue;
                }
                let val: Value = serde_json::from_str(line_trimmed).with_context(|| {
                    format!(
                        "Failed parsing JSON ({array_or_obj_err}) or NDJSON line {}",
                        line_idx + 1
                    )
                })?;
                match val {
                    Value::Object(map) => rows.push(map),
                    other => bail!(
                        "NDJSON line {} must be an object, got {}",
                        line_idx + 1,
                        other
                    ),
                }
            }
            if rows.is_empty() {
                bail!("JSON data source contains no objects");
            }
            Ok(rows)
        }
    }
}

async fn load_postgres_rows(
    connection: &str,
    query: &str,
    env: &str,
    pool_manager: Option<&crate::engine::pool::PoolManager>,
) -> Result<Vec<DataRow>> {
    use sqlx::{Column as _, Row as _};

    let (pool, close_after) = if let Some(pm) = pool_manager
        && let Some(conn_prof) = pm.registry.resolve_connection_with_vars(
            env,
            connection,
            Some(&pm.resolved_variables),
            pm.strict_variables,
        )? {
        if conn_prof.spec.protocol != crate::profiles::ConnectionProtocol::Postgres {
            bail!(
                "Database data_source connection profile '{}' uses protocol '{}', expected 'postgres'",
                connection,
                conn_prof.spec.protocol.as_str()
            );
        }
        let auth = if let Some(inline_auth) = &conn_prof.spec.auth {
            Some(crate::engine::pool::ResolvedAuthSource::Inline {
                env: conn_prof.env.clone(),
                key: format!("conn:{}", conn_prof.name),
                version: conn_prof.version,
                auth: inline_auth.clone(),
            })
        } else if let Some(auth_name) = conn_prof.spec.auth_profile.as_deref() {
            pm.registry
                .resolve_auth_with_vars(
                    env,
                    auth_name,
                    Some(&pm.resolved_variables),
                    pm.strict_variables,
                )?
                .map(crate::engine::pool::ResolvedAuthSource::Profile)
        } else {
            None
        };
        let tls = if let Some(inline_tls) = &conn_prof.spec.tls {
            Some(crate::profiles::StoredProfile {
                name: format!("conn:{}", conn_prof.name),
                env: conn_prof.env.clone(),
                version: conn_prof.version,
                updated_at: conn_prof.updated_at,
                spec: inline_tls.clone(),
            })
        } else if let Some(tls_name) = conn_prof.spec.tls_profile.as_deref() {
            pm.registry.resolve_tls(env, tls_name)?
        } else {
            None
        };
        let p = pm
            .get_postgres_pool(Some(&conn_prof), None, auth.as_ref(), tls.as_ref())
            .await?;
        (p, false)
    } else {
        let p = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(5))
            .connect(connection)
            .await
            .with_context(|| "Failed to connect to Postgres data source")?;
        (p, true)
    };

    let rows_res = sqlx::query(query).fetch_all(&pool).await;
    if close_after {
        pool.close().await;
    }
    let pg_rows = rows_res.with_context(|| "Failed to execute Postgres data source query")?;

    if pg_rows.is_empty() {
        bail!("Database data source query returned no rows");
    }

    let mut out = Vec::with_capacity(pg_rows.len());
    for pg_row in &pg_rows {
        let mut map = DataRow::new();
        for col in pg_row.columns() {
            let col_name = col.name();
            map.insert(col_name.to_string(), extract_pg_cell(pg_row, col_name));
        }
        out.push(map);
    }

    Ok(out)
}

fn extract_pg_cell(row: &sqlx::postgres::PgRow, col_name: &str) -> Value {
    use sqlx::Row as _;

    if let Ok(opt) = row.try_get::<Option<String>, _>(col_name) {
        return opt.map(Value::String).unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<i64>, _>(col_name) {
        return opt.map(|v| Value::Number(v.into())).unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<i32>, _>(col_name) {
        return opt.map(|v| Value::Number(v.into())).unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<i16>, _>(col_name) {
        return opt.map(|v| Value::Number(v.into())).unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<f64>, _>(col_name) {
        return opt
            .and_then(|v| serde_json::Number::from_f64(v).map(Value::Number))
            .unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<f32>, _>(col_name) {
        return opt
            .and_then(|v| serde_json::Number::from_f64(f64::from(v)).map(Value::Number))
            .unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<bool>, _>(col_name) {
        return opt.map(Value::Bool).unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<uuid::Uuid>, _>(col_name) {
        return opt
            .map(|u| Value::String(u.to_string()))
            .unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>(col_name) {
        return opt
            .map(|dt| Value::String(dt.to_rfc3339()))
            .unwrap_or(Value::Null);
    }
    if let Ok(opt) = row.try_get::<Option<Value>, _>(col_name) {
        return opt.unwrap_or(Value::Null);
    }
    Value::Null
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_csv_rows_quotes_bom_unicode_and_leading_zeros() {
        let csv = "\u{feff}id,name,note,password\r\n\"00123\",\"José, Silva\",\"Line1\n\"\"quoted\"\"\",pw-1\r\n00456,Alice,ok,pw-2\r\n\r\n";
        let rows = parse_csv_rows(csv).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["id"], "00123");
        assert_eq!(rows[0]["name"], "José, Silva");
        assert_eq!(rows[0]["note"], "Line1\n\"quoted\"");
        assert_eq!(rows[0]["password"], "pw-1");
        assert_eq!(rows[1]["id"], "00456");

        let header_only = "id,name\n";
        assert!(parse_csv_rows(header_only).is_err());

        let unclosed = "id,name\n\"001,Alice\n";
        assert!(parse_csv_rows(unclosed).is_err());
    }

    #[test]
    fn test_parse_json_rows_array_object_ndjson_and_errors() {
        let arr = parse_json_rows(r#"[{"code":"001","nested":{"k":"v"}},{"code":"002"}]"#).unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["nested"]["k"], "v");

        let single = parse_json_rows(r#"{"code":"009"}"#).unwrap();
        assert_eq!(single.len(), 1);
        assert_eq!(single[0]["code"], "009");

        let ndjson = parse_json_rows("{\"a\":1}\n{\"a\":2}\n").unwrap();
        assert_eq!(ndjson.len(), 2);
        assert_eq!(ndjson[1]["a"], 2);

        assert!(parse_json_rows("[]").is_err());
        assert!(parse_json_rows("[1, 2]").is_err());
    }

    #[test]
    fn test_sampling_modes_sequential_shuffle_random_and_faker_referential_integrity() {
        let rows =
            parse_csv_rows("id,email\n001,a@example.com\n002,b@example.com\n003,c@example.com")
                .unwrap();

        let seq = LoadedTabularSource::new(rows.clone(), SamplingMode::Sequential);
        let seq_ids: Vec<String> = (0..5)
            .map(|_| seq.next_row()["id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(seq_ids, vec!["001", "002", "003", "001", "002"]);

        let shuffle = LoadedTabularSource::new(rows.clone(), SamplingMode::Shuffle);
        let cycle1: HashSet<String> = (0..3)
            .map(|_| shuffle.next_row()["id"].as_str().unwrap().to_string())
            .collect();
        let cycle2: HashSet<String> = (0..3)
            .map(|_| shuffle.next_row()["id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(cycle1.len(), 3);
        assert_eq!(cycle2.len(), 3);

        let random = LoadedTabularSource::new(rows.clone(), SamplingMode::Random);
        for _ in 0..10 {
            let id = random.next_row()["id"].as_str().unwrap().to_string();
            assert!(["001", "002", "003"].contains(&id.as_str()));
        }

        // Test Faker with from_source referential integrity
        let faker_fields: HashMap<String, String> = [
            ("orderId".to_string(), "uuid".to_string()),
            (
                "customerEmail".to_string(),
                "from_source(customers.email)".to_string(),
            ),
            ("amount".to_string(), "decimal(10, 50)".to_string()),
        ]
        .into_iter()
        .collect();

        let registry = DataSourceRegistry {
            sources: vec![
                ("customers".to_string(), DataSourceKind::Tabular(seq)),
                (
                    "fake_orders".to_string(),
                    DataSourceKind::Faker(FakerSource::new(&faker_fields)),
                ),
            ],
            strict_variables: false,
        };

        let mut ctx = VuContext::new("r1".to_string(), 0);
        registry.seed_context(&mut ctx).unwrap();
        let cust_email = ctx.get("customers.email").unwrap().clone();
        assert_eq!(ctx.get("fake_orders.customerEmail"), Some(&cust_email));
        assert!(ctx.get("fake_orders.orderId").unwrap().len() >= 32);
        let amt: f64 = ctx.get("fake_orders.amount").unwrap().parse().unwrap();
        assert!((10.0..=50.0).contains(&amt));
    }
}
