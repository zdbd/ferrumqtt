use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use ferrumqtt_auth::{AclEffect, AclRule, SecurityConfig, UserEntry};
use ferrumqtt_core::BrokerOptions;
use serde::{Deserialize, Serialize};

/// Top-level TOML configuration for `ferrumqttd`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct BrokerConfig {
    pub server: ServerConfig,
    pub listeners: ListenersConfig,
    pub storage: StorageConfig,
    pub security: SecurityFileConfig,
    pub logging: LoggingConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub node_name: String,
    pub max_connections: usize,
    pub max_packet_size: u32,
    pub receive_maximum: u16,
    pub topic_alias_max: u16,
    pub max_qos: u8,
    pub default_keep_alive: u16,
    pub max_inflight_queue: usize,
    pub sys_interval_secs: u64,
    pub shutdown_timeout_secs: u64,
    pub pid_file: Option<PathBuf>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            node_name: "ferrumqtt@localhost".into(),
            max_connections: 100_000,
            max_packet_size: 4 * 1024 * 1024,
            receive_maximum: 65_535,
            topic_alias_max: 64,
            max_qos: 2,
            default_keep_alive: 60,
            max_inflight_queue: 16_384,
            sys_interval_secs: 10,
            shutdown_timeout_secs: 10,
            pid_file: None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ListenersConfig {
    pub tcp: TcpListenerConfig,
    pub tls: TlsListenerConfig,
    pub ws: WsListenerConfig,
    pub http_admin: HttpAdminConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TcpListenerConfig {
    pub enabled: bool,
    pub bind: String,
}

impl Default for TcpListenerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            bind: "0.0.0.0:1883".into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TlsListenerConfig {
    pub enabled: bool,
    pub bind: String,
    pub cert_path: Option<PathBuf>,
    pub key_path: Option<PathBuf>,
    pub ca_path: Option<PathBuf>,
    pub require_client_cert: bool,
}

impl Default for TlsListenerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: "0.0.0.0:8883".into(),
            cert_path: None,
            key_path: None,
            ca_path: None,
            require_client_cert: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WsListenerConfig {
    pub enabled: bool,
    pub bind: String,
    pub path: String,
}

impl Default for WsListenerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: "0.0.0.0:8083".into(),
            path: "/mqtt".into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HttpAdminConfig {
    pub enabled: bool,
    pub bind: String,
}

impl Default for HttpAdminConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            bind: "127.0.0.1:9090".into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    pub engine: String,
    pub data_dir: PathBuf,
    pub compact_threshold_ops: usize,
    pub sync_on_write: bool,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            engine: "wal".into(),
            data_dir: PathBuf::from("./data"),
            compact_threshold_ops: 10_000,
            sync_on_write: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SecurityFileConfig {
    pub allow_anonymous: bool,
    pub default_acl: AclEffect,
    pub use_client_cert_cn: bool,
    pub external_acl_file: Option<PathBuf>,
    pub users: Vec<UserEntry>,
    pub acl: Vec<AclRule>,
}

impl Default for SecurityFileConfig {
    fn default() -> Self {
        Self {
            allow_anonymous: true,
            default_acl: AclEffect::Allow,
            use_client_cert_cn: false,
            external_acl_file: None,
            users: Vec::new(),
            acl: Vec::new(),
        }
    }
}

/// Format accepted in `external_acl_file` (`users_acl.toml`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ExternalAclFile {
    pub users: Vec<UserEntry>,
    pub acl: Vec<AclRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub level: String,
    pub format: String,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".into(),
            format: "pretty".into(),
        }
    }
}

impl BrokerConfig {
    pub fn load_from_file(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        let cfg: BrokerConfig = toml::from_str(&raw)
            .with_context(|| format!("failed to parse TOML config {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        if self.server.max_qos > 2 {
            anyhow::bail!("server.max_qos must be 0, 1, or 2");
        }
        if self.server.receive_maximum == 0 {
            anyhow::bail!("server.receive_maximum must be >= 1");
        }
        if self.server.max_packet_size < 16 {
            anyhow::bail!("server.max_packet_size must be >= 16");
        }
        match self.storage.engine.as_str() {
            "wal" | "memory" => {}
            other => anyhow::bail!("unsupported storage.engine '{other}' (use 'wal' or 'memory')"),
        }
        match self.logging.format.as_str() {
            "pretty" | "json" => {}
            other => anyhow::bail!("unsupported logging.format '{other}' (use 'pretty' or 'json')"),
        }
        if self.listeners.tls.enabled
            && (self.listeners.tls.cert_path.is_none() || self.listeners.tls.key_path.is_none())
        {
            anyhow::bail!("listeners.tls.enabled=true requires cert_path and key_path");
        }
        if self.listeners.ws.enabled && !self.listeners.ws.path.starts_with('/') {
            anyhow::bail!("listeners.ws.path must start with '/'");
        }
        Ok(())
    }

    pub fn to_broker_options(&self) -> BrokerOptions {
        BrokerOptions {
            node_name: self.server.node_name.clone(),
            max_connections: self.server.max_connections,
            max_packet_size: self.server.max_packet_size,
            receive_maximum: self.server.receive_maximum,
            topic_alias_max: self.server.topic_alias_max,
            max_qos: self.server.max_qos,
            default_keep_alive: self.server.default_keep_alive,
            max_inflight_queue: self.server.max_inflight_queue,
            sys_interval_secs: self.server.sys_interval_secs,
        }
    }

    /// Loads merged security configuration (inline users/ACL + optional `external_acl_file`).
    pub fn load_security_config(&self, config_path: Option<&Path>) -> Result<SecurityConfig> {
        let mut users = self.security.users.clone();
        let mut acl = self.security.acl.clone();

        if let Some(ext) = &self.security.external_acl_file {
            let resolved = if ext.is_absolute() {
                ext.clone()
            } else if let Some(base) = config_path.and_then(|p| p.parent()) {
                base.join(ext)
            } else {
                ext.clone()
            };
            let raw = std::fs::read_to_string(&resolved).with_context(|| {
                format!("failed to read external ACL file {}", resolved.display())
            })?;
            let parsed: ExternalAclFile = toml::from_str(&raw).with_context(|| {
                format!("failed to parse external ACL file {}", resolved.display())
            })?;
            users.extend(parsed.users);
            acl.extend(parsed.acl);
        }

        Ok(SecurityConfig {
            allow_anonymous: self.security.allow_anonymous,
            default_acl: self.security.default_acl,
            use_client_cert_cn: self.security.use_client_cert_cn,
            users,
            acl,
        })
    }
}
