use clap::{Parser, Subcommand, ValueEnum};
use std::path::PathBuf;

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
pub enum OutputFormat {
    Pretty,
    Json,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
pub enum McpTransportArg {
    Sse,
    Stdio,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
pub enum LogFormatArg {
    Text,
    Json,
}

#[derive(Parser, Debug)]
#[command(author, version, about = "evento — AI-first multi-protocol integration, chaos, and load testing platform", long_about = None)]
pub struct Cli {
    /// Log output format: text or json (overrides EVENTO_LOG_FORMAT)
    #[arg(long, global = true, value_enum)]
    pub log_format: Option<LogFormatArg>,

    /// Optional OpenTelemetry OTLP gRPC endpoint (overrides OTEL_EXPORTER_OTLP_ENDPOINT)
    #[arg(long, global = true, value_name = "URL")]
    pub otlp_endpoint: Option<String>,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Execute a YAML test plan locally
    Run {
        /// Path to the YAML test plan
        #[arg(short, long, value_name = "FILE")]
        plan: PathBuf,

        /// Output format: pretty or json
        #[arg(short, long, value_enum, default_value_t = OutputFormat::Pretty)]
        format: OutputFormat,

        /// Persistent data directory (defaults to an ephemeral temp directory per local run)
        #[arg(long, value_name = "DIR")]
        data_dir: Option<PathBuf>,

        /// Fail steps cleanly when any ${...} interpolation variable is unresolved
        #[arg(long, default_value_t = false)]
        strict_vars: bool,

        /// Path to YAML profiles file (defaults to ~/.evento/profiles.yaml if present)
        #[arg(long, value_name = "FILE")]
        profiles: Option<PathBuf>,

        /// Environment namespace override (e.g. dev, stage, prod)
        #[arg(long, value_name = "ENV")]
        env: Option<String>,
    },
    /// Statically parse and compile a YAML test plan without executing it
    Validate {
        /// Path to the YAML test plan
        #[arg(short, long, value_name = "FILE")]
        plan: PathBuf,

        /// Path to YAML profiles file (defaults to ~/.evento/profiles.yaml if present)
        #[arg(long, value_name = "FILE")]
        profiles: Option<PathBuf>,

        /// Environment namespace override for profile reference validation
        #[arg(long, value_name = "ENV")]
        env: Option<String>,
    },
    /// Start the Evento MCP Server for AI agent workflows
    Mcp {
        /// Transport mode: sse or stdio
        #[arg(short, long, value_enum, default_value_t = McpTransportArg::Sse)]
        transport: McpTransportArg,

        /// Host interface for SSE transport
        #[arg(long, default_value = "0.0.0.0")]
        host: String,

        /// Port for SSE transport
        #[arg(short, long, default_value_t = 8090)]
        port: u16,

        /// Optional remote Evento server URL (e.g. http://localhost:8080)
        #[arg(short, long, value_name = "URL")]
        server: Option<String>,

        /// Local Sled data directory when running standalone embedded MCP
        #[arg(long, value_name = "DIR")]
        data_dir: Option<PathBuf>,
    },
    /// Start the Evento Server (Admin UI, REST API, Simulator, and optional MCP SSE)
    Server {
        /// Host address to bind
        #[arg(long, default_value = "0.0.0.0")]
        host: String,

        /// Port to run the REST API and Admin UI on (Simulator runs on port + 1)
        #[arg(short, long, default_value_t = 8080)]
        port: u16,

        /// Port to run the embedded MCP SSE server on
        #[arg(long, default_value_t = 8090)]
        mcp_port: u16,

        /// Disable the embedded MCP SSE server
        #[arg(long, default_value_t = false)]
        no_mcp: bool,

        /// Optional Postgres analytics connection URL (falls back to Sled-only if omitted or offline)
        #[arg(long, value_name = "URL")]
        postgres_url: Option<String>,

        /// Persistent Sled data directory
        #[arg(long, value_name = "DIR")]
        data_dir: Option<PathBuf>,

        /// Maximum concurrent test runs
        #[arg(long)]
        max_concurrent_runs: Option<usize>,

        /// Maximum concurrent active Virtual Users
        #[arg(long)]
        max_active_vus: Option<u32>,

        /// Optional YAML profiles file to seed into Sled on startup
        #[arg(long, value_name = "FILE")]
        profiles: Option<PathBuf>,
    },
    /// Manage environment-namespaced auth, TLS, and connection profiles
    Profiles {
        /// Optional remote Evento server URL (e.g. http://localhost:8080)
        #[arg(short, long, global = true, value_name = "URL")]
        server: Option<String>,

        /// Local Sled data directory when operating without --server
        #[arg(long, global = true, value_name = "DIR")]
        data_dir: Option<PathBuf>,

        #[command(subcommand)]
        action: ProfileCommands,
    },
}

#[derive(Subcommand, Debug)]
pub enum ProfileCommands {
    /// List profiles (filtered optionally by environment and kind)
    List {
        #[arg(long, value_name = "ENV")]
        env: Option<String>,
        #[arg(long, value_name = "KIND")]
        kind: Option<String>,
    },
    /// Fetch a single masked profile by environment, kind, and name
    Get {
        #[arg(long, default_value = "default", value_name = "ENV")]
        env: String,
        #[arg(long, value_name = "KIND")]
        kind: String,
        name: String,
    },
    /// Create a new profile from a YAML/JSON definition file
    Create {
        #[arg(long, default_value = "default", value_name = "ENV")]
        env: String,
        #[arg(long, value_name = "KIND")]
        kind: String,
        name: String,
        #[arg(short, long, value_name = "FILE")]
        file: PathBuf,
    },
    /// Update an existing profile from a YAML/JSON definition file
    Update {
        #[arg(long, default_value = "default", value_name = "ENV")]
        env: String,
        #[arg(long, value_name = "KIND")]
        kind: String,
        name: String,
        #[arg(short, long, value_name = "FILE")]
        file: PathBuf,
    },
    /// Delete a profile (fails with conflict if referenced unless --force is passed)
    Delete {
        #[arg(long, default_value = "default", value_name = "ENV")]
        env: String,
        #[arg(long, value_name = "KIND")]
        kind: String,
        name: String,
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Validate TLS/mTLS certificates, private key match, and X.509 expiry metadata
    ValidateTls {
        #[arg(short, long, value_name = "FILE")]
        file: Option<PathBuf>,
        #[arg(long, value_name = "PATH")]
        ca_cert: Option<String>,
        #[arg(long, value_name = "PATH")]
        client_cert: Option<String>,
        #[arg(long, value_name = "PATH")]
        client_key: Option<String>,
        #[arg(long, value_name = "HOST")]
        domain_name: Option<String>,
        #[arg(long, default_value_t = false)]
        insecure_skip_verify: bool,
    },
}
