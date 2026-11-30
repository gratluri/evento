use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::time::Duration;

/// Parses human-readable duration strings such as `"250ms"`, `"5s"`, `"2m"`, `"1h"`.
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
            .map(|m| Duration::from_secs(m * 60))
    } else if let Some(h_str) = trimmed.strip_suffix('h') {
        h_str
            .trim()
            .parse::<u64>()
            .ok()
            .map(|h| Duration::from_secs(h * 3600))
    } else {
        None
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

        Self {
            data_dir,
            sled_cache_capacity: 1024 * 1024 * 1024,
            sled_flush_interval_ms: 2000,
            health_check_interval_ms: 60_000,
            postgres_url,
            max_concurrent_runs,
            max_active_vus,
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
        assert_eq!(parse_duration(" 15s "), Some(Duration::from_secs(15)));
        assert_eq!(parse_duration("invalid"), None);
    }
}
