use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::fs;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Settings {
    pub server: ServerConfig,
    pub history: HistoryConfig,
    #[serde(default)]
    pub otlp: OtlpConfig,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct OtlpConfig {
    pub enabled: bool,
    pub grpc_port: Option<u16>,
    pub http_enabled: bool,
    pub max_queue_batches: usize,
    pub batch_size: usize,
    pub flush_interval_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_token: Option<String>,
}

impl std::fmt::Debug for OtlpConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtlpConfig")
            .field("enabled", &self.enabled)
            .field("grpc_port", &self.grpc_port)
            .field("http_enabled", &self.http_enabled)
            .field("max_queue_batches", &self.max_queue_batches)
            .field("batch_size", &self.batch_size)
            .field("flush_interval_ms", &self.flush_interval_ms)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

impl Default for OtlpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            grpc_port: Some(4317),
            http_enabled: true,
            max_queue_batches: 1024,
            batch_size: 2000,
            flush_interval_ms: 1000,
            auth_token: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub max_applications: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryConfig {
    /// Path to Spark event logs directory
    pub log_directory: String,

    /// Maximum number of applications to retain in memory
    pub max_applications: usize,

    /// Update interval in seconds for checking new event logs
    pub update_interval_seconds: u64,

    /// Maximum number of applications to return in a single request
    pub max_apps_per_request: usize,

    /// Enable event log compression support
    pub compression_enabled: bool,

    /// Directory for DuckDB database storage
    pub database_directory: Option<String>,

    /// HDFS configuration (optional)
    pub hdfs: Option<HdfsConfig>,

    /// S3 configuration (optional)
    pub s3: Option<S3Config>,

    /// Circuit breaker configuration (optional)
    pub circuit_breaker: Option<CircuitBreakerConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HdfsConfig {
    /// HDFS namenode URL (e.g., hdfs://namenode:9000)
    pub namenode_url: String,

    /// Connection timeout in milliseconds
    pub connection_timeout_ms: Option<u64>,

    /// Read timeout in milliseconds  
    pub read_timeout_ms: Option<u64>,

    /// Kerberos authentication configuration
    pub kerberos: Option<KerberosConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KerberosConfig {
    /// Kerberos principal (e.g., user@REALM.COM)
    pub principal: String,

    /// Path to keytab file
    pub keytab_path: Option<String>,

    /// Path to krb5.conf file
    pub krb5_config_path: Option<String>,

    /// Kerberos realm
    pub realm: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3Config {
    /// S3 bucket name
    pub bucket_name: String,

    /// AWS region (e.g., us-east-1)
    pub region: Option<String>,

    /// Custom S3 endpoint URL (for S3-compatible services like MinIO)
    pub endpoint_url: Option<String>,

    /// AWS access key ID
    pub access_key_id: Option<String>,

    /// AWS secret access key
    pub secret_access_key: Option<String>,

    /// AWS session token (for temporary credentials)
    pub session_token: Option<String>,

    /// Connection timeout in milliseconds
    pub connection_timeout_ms: Option<u64>,

    /// Read timeout in milliseconds
    pub read_timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CircuitBreakerConfig {
    /// Enable circuit breaker functionality
    pub enabled: bool,

    /// Number of failures before opening the circuit
    pub failure_threshold: u64,

    /// Number of successes to close circuit from half-open state
    pub success_threshold: u64,

    /// Time to wait before moving from open to half-open state (in seconds)
    pub timeout_duration_secs: u64,

    /// Time window for counting failures (in seconds)
    pub window_duration_secs: u64,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            failure_threshold: 10,
            success_threshold: 5,
            timeout_duration_secs: 15,
            window_duration_secs: 60,
        }
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            server: ServerConfig {
                host: "127.0.0.1".to_string(),
                port: 18080,
                max_applications: 1000,
            },
            history: HistoryConfig {
                log_directory: "./test-data/spark-events".to_string(),
                max_applications: 1000,
                update_interval_seconds: 10,
                max_apps_per_request: 100,
                compression_enabled: true,
                database_directory: Some("./data".to_string()),
                hdfs: None,
                s3: None,
                circuit_breaker: Some(CircuitBreakerConfig::default()),
            },
            otlp: OtlpConfig::default(),
        }
    }
}

impl Settings {
    pub fn load(config_path: &str) -> Result<Self> {
        if std::path::Path::new(config_path).exists() {
            let contents = fs::read_to_string(config_path)?;
            let settings: Settings = toml::from_str(&contents)?;
            Ok(settings)
        } else {
            tracing::warn!("Config file not found: {}. Using defaults.", config_path);
            Ok(Settings::default())
        }
    }
}
