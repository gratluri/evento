use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::time::Duration;

/// Parses human-readable duration strings such as `"250ms"`, `"5s"`, `"2m"`, `"1h"`, `"30d"`.
#[must_use]
pub fn parse_duration(s: &str) -> Option<Duration> {
    let trimmed = s.trim();
    if let Some(ms_str) = trimmed.strip_suffix("ms") {
        ms_str.trim().parse::<u64>().ok().map(Duration::from_millis)
    } else if let Some(s_str) = trimmed.strip_suffix('s') {
        s_str.trim().parse::<u64>().ok().map(Duration::from_secs)
    } else if let Some(m_str) = trimmed.strip_suffix('m') {
        m_str
            .trim()
            .parse::<u64>()
            .ok()
            .and_then(|m| m.checked_mul(60))
            .map(Duration::from_secs)
    } else if let Some(h_str) = trimmed.strip_suffix('h') {
        h_str
            .trim()
            .parse::<u64>()
            .ok()
            .and_then(|h| h.checked_mul(3600))
            .map(Duration::from_secs)
    } else if let Some(d_str) = trimmed.strip_suffix('d') {
        d_str
            .trim()
            .parse::<u64>()
            .ok()
            .and_then(|d| d.checked_mul(86_400))
            .map(Duration::from_secs)
    } else {
        None
    }
}

/// Parses a Sled run retention TTL string (`"0"` disables TTL pruning; e.g. `"30d"`, `"72h"`).
pub fn parse_retention_ttl(s: &str) -> Result<Option<Duration>, String> {
    let trimmed = s.trim();
    if matches!(trimmed, "0" | "0ms" | "0s" | "0m" | "0h" | "0d") {
        return Ok(None);
    }
    let dur = parse_duration(trimmed).ok_or_else(|| {
        format!(
            "invalid retention TTL '{}': expected duration like '30d', '72h', '10m', or '0' to disable",
            s
        )
    })?;
    if dur.is_zero() {
        Ok(None)
    } else {
        Ok(Some(dur))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    /// Root directory for all persistent data. Default: ~/.evento/data
    pub data_dir: PathBuf,

    /// Sled cache capacity in bytes (default: 1GB = 1024 * 1024 * 1024)
    pub sled_cache_capacity: u64,

    /// Sled flush interval in milliseconds (default: 2000)
    pub sled_flush_interval_ms: u64,

    /// Optional external Postgres URL for analytics data (set via DATABASE_URL or --postgres-url)
    pub postgres_url: Option<String>,

    /// Interval in milliseconds to run background health checks (default: 60000)
    pub health_check_interval_ms: u64,

    /// Maximum concurrent test runs permitted by the server limiter
    pub max_concurrent_runs: usize,

    /// Maximum total active Virtual Users permitted concurrently
    pub max_active_vus: u32,

    /// Retention TTL for terminal runs in Sled (`None` disables TTL pruning; default: 30d)
    pub retention_ttl: Option<Duration>,

    /// Optional maximum completed run count retained in Sled
    pub retention_max_runs: Option<usize>,

    /// Background Sled retention sweep interval (default: 10m)
    pub retention_sweep_interval: Duration,
}

impl Default for StorageConfig {
    fn default() -> Self {
        let mut data_dir = dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
        data_dir.push(".evento");
        data_dir.push("data");

        let postgres_url = std::env::var("DATABASE_URL")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let max_concurrent_runs = std::env::var("EVENTO_MAX_CONCURRENT_RUNS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(10);

        let max_active_vus = std::env::var("EVENTO_MAX_ACTIVE_VUS")
            .ok()
            .and_then(|s| s.parse::<u32>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(500);

        let retention_ttl = std::env::var("EVENTO_RETENTION_TTL")
            .ok()
            .and_then(|s| parse_retention_ttl(&s).ok())
            .unwrap_or(Some(Duration::from_secs(30 * 86_400)));

        let retention_max_runs = std::env::var("EVENTO_RETENTION_MAX_RUNS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&v| v > 0);

        let retention_sweep_interval = std::env::var("EVENTO_RETENTION_SWEEP_INTERVAL")
            .ok()
            .and_then(|s| parse_duration(&s))
            .filter(|d| !d.is_zero())
            .unwrap_or(Duration::from_secs(600));

        Self {
            data_dir,
            sled_cache_capacity: 1024 * 1024 * 1024,
            sled_flush_interval_ms: 2000,
            health_check_interval_ms: 60_000,
            postgres_url,
            max_concurrent_runs,
            max_active_vus,
            retention_ttl,
            retention_max_runs,
            retention_sweep_interval,
        }
    }
}

impl StorageConfig {
    #[must_use]
    pub fn sled_dir(&self) -> PathBuf {
        self.data_dir.join("sled")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_paths() {
        let config = StorageConfig::default();
        let sled = config.sled_dir();

        assert!(sled.ends_with("sled"));
        assert_eq!(config.max_concurrent_runs, 10);
        assert_eq!(config.max_active_vus, 500);
    }

    #[test]
    fn test_parse_duration_units() {
        assert_eq!(parse_duration("250ms"), Some(Duration::from_millis(250)));
        assert_eq!(parse_duration("5s"), Some(Duration::from_secs(5)));
        assert_eq!(parse_duration("2m"), Some(Duration::from_secs(120)));
        assert_eq!(parse_duration("1h"), Some(Duration::from_secs(3600)));
        assert_eq!(
            parse_duration("30d"),
            Some(Duration::from_secs(30 * 86_400))
        );
        assert_eq!(parse_duration(" 15s "), Some(Duration::from_secs(15)));
        assert_eq!(parse_duration("invalid"), None);
    }

    #[test]
    fn test_parse_retention_ttl_valid_zero_and_invalid() {
        assert_eq!(
            parse_retention_ttl("30d").unwrap(),
            Some(Duration::from_secs(30 * 86_400))
        );
        assert_eq!(
            parse_retention_ttl("72h").unwrap(),
            Some(Duration::from_secs(72 * 3600))
        );
        assert_eq!(parse_retention_ttl("0").unwrap(), None);
        assert_eq!(parse_retention_ttl(" 0d ").unwrap(), None);
        assert!(parse_retention_ttl("bogus").is_err());
        assert!(parse_retention_ttl("").is_err());
    }
}
