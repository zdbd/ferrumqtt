pub mod admin;
pub mod config;
pub mod systemd;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use ferrumqtt_auth::SecurityManager;
use ferrumqtt_core::transport::{tcp, tls, ws};
use ferrumqtt_core::BrokerState;
use ferrumqtt_storage::{MemoryStorage, StorageBackend, WalStorage};
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::admin::{serve_admin, AdminAppState, ReloadCallback};
use crate::config::BrokerConfig;

/// Actual bound listener addresses (useful for tests binding port `:0`).
#[derive(Debug, Clone)]
pub struct BoundAddrs {
    pub tcp: Option<SocketAddr>,
    pub tls: Option<SocketAddr>,
    pub ws: Option<SocketAddr>,
    pub admin: Option<SocketAddr>,
}

/// Handle to a running broker instance.
pub struct RunningBroker {
    pub broker: Arc<BrokerState>,
    pub addrs: BoundAddrs,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    bg_tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl RunningBroker {
    pub async fn shutdown(self, timeout: Duration) {
        let _ = self.shutdown_tx.send(true);
        self.broker.graceful_shutdown(timeout).await;
        for t in self.tasks {
            let _ = tokio::time::timeout(Duration::from_secs(2), t).await;
        }
        for t in self.bg_tasks {
            let _ = tokio::time::timeout(Duration::from_secs(2), t).await;
        }
    }
}

pub fn build_storage(cfg: &BrokerConfig) -> Result<Arc<dyn StorageBackend>> {
    match cfg.storage.engine.as_str() {
        "memory" => Ok(Arc::new(MemoryStorage::new())),
        "wal" => {
            let wal = WalStorage::open(
                &cfg.storage.data_dir,
                cfg.storage.compact_threshold_ops,
                cfg.storage.sync_on_write,
            )
            .with_context(|| {
                format!(
                    "failed to open WAL storage at {}",
                    cfg.storage.data_dir.display()
                )
            })?;
            Ok(Arc::new(wal))
        }
        other => anyhow::bail!("unsupported storage engine: {other}"),
    }
}

pub type LogReloadHook = Arc<dyn Fn(&str) -> Result<()> + Send + Sync>;

/// Spawns all enabled listeners, Admin API, and background broker tasks.
pub async fn start_broker(
    cfg: BrokerConfig,
    config_path: Option<PathBuf>,
    log_reload_hook: Option<LogReloadHook>,
) -> Result<(RunningBroker, ReloadCallback)> {
    let security_cfg = cfg.load_security_config(config_path.as_deref())?;
    let security = Arc::new(SecurityManager::new(security_cfg));
    let storage = build_storage(&cfg)?;
    let broker =
        BrokerState::from_storage(cfg.to_broker_options(), Arc::clone(&security), storage)?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut tasks = Vec::new();
    let mut addrs = BoundAddrs {
        tcp: None,
        tls: None,
        ws: None,
        admin: None,
    };

    // TCP listener
    if cfg.listeners.tcp.enabled {
        let l = TcpListener::bind(&cfg.listeners.tcp.bind)
            .await
            .with_context(|| format!("failed to bind TCP listener {}", cfg.listeners.tcp.bind))?;
        addrs.tcp = Some(l.local_addr()?);
        tasks.push(tokio::spawn(tcp::serve_tcp(
            l,
            Arc::clone(&broker),
            shutdown_rx.clone(),
        )));
    }

    // TLS / mTLS listener
    if cfg.listeners.tls.enabled {
        let cert = cfg
            .listeners
            .tls
            .cert_path
            .as_deref()
            .context("missing listeners.tls.cert_path")?;
        let key = cfg
            .listeners
            .tls
            .key_path
            .as_deref()
            .context("missing listeners.tls.key_path")?;
        let tls_cfg = tls::build_tls_config(
            cert,
            key,
            cfg.listeners.tls.ca_path.as_deref(),
            cfg.listeners.tls.require_client_cert,
        )?;
        let l = TcpListener::bind(&cfg.listeners.tls.bind)
            .await
            .with_context(|| format!("failed to bind TLS listener {}", cfg.listeners.tls.bind))?;
        addrs.tls = Some(l.local_addr()?);
        tasks.push(tokio::spawn(tls::serve_tls(
            l,
            tls_cfg,
            Arc::clone(&broker),
            shutdown_rx.clone(),
        )));
    }

    // WebSocket listener
    if cfg.listeners.ws.enabled {
        let l = TcpListener::bind(&cfg.listeners.ws.bind)
            .await
            .with_context(|| format!("failed to bind WS listener {}", cfg.listeners.ws.bind))?;
        addrs.ws = Some(l.local_addr()?);
        tasks.push(tokio::spawn(ws::serve_ws(
            l,
            cfg.listeners.ws.path.clone(),
            Arc::clone(&broker),
            shutdown_rx.clone(),
        )));
    }

    // Hot-reload closure shared by SIGHUP and POST /api/v1/reload
    let reload_security = Arc::clone(&security);
    let reload_cfg_path = config_path.clone();
    let reload_fallback = cfg.clone();
    let reload_fn: ReloadCallback = Arc::new(move || {
        systemd::notify_reloading();
        let new_cfg = match &reload_cfg_path {
            Some(p) => BrokerConfig::load_from_file(p)?,
            None => reload_fallback.clone(),
        };
        let new_sec = new_cfg.load_security_config(reload_cfg_path.as_deref())?;
        let (anon, users, rules) = (
            new_sec.allow_anonymous,
            new_sec.users.len(),
            new_sec.acl.len(),
        );
        reload_security.reload(new_sec);
        if let Some(hook) = &log_reload_hook {
            hook(&new_cfg.logging.level)?;
        }
        systemd::notify_ready();
        Ok(format!(
            "reloaded (allow_anonymous={anon}, users={users}, acl_rules={rules}, level={})",
            new_cfg.logging.level
        ))
    });

    // HTTP Admin API listener & embedded Web Console
    if cfg.listeners.http_admin.enabled {
        let l = TcpListener::bind(&cfg.listeners.http_admin.bind)
            .await
            .with_context(|| {
                format!(
                    "failed to bind HTTP Admin listener {}",
                    cfg.listeners.http_admin.bind
                )
            })?;
        addrs.admin = Some(l.local_addr()?);
        let listeners_info = crate::admin::ListenersInfo {
            tcp: addrs.tcp.map(|a| a.to_string()),
            tls: addrs.tls.map(|a| a.to_string()),
            ws: addrs.ws.map(|a| format!("{a}{}", cfg.listeners.ws.path)),
            admin: addrs.admin.map(|a| a.to_string()),
        };
        let admin_state = AdminAppState {
            broker: Arc::clone(&broker),
            reload_fn: Arc::clone(&reload_fn),
            listeners: listeners_info,
        };
        tasks.push(tokio::spawn(serve_admin(
            l,
            admin_state,
            shutdown_rx.clone(),
        )));
    }

    if let Some(wd) = systemd::spawn_watchdog_if_configured(shutdown_rx) {
        tasks.push(wd);
    }

    let bg_tasks = broker.start_background_tasks();
    Ok((
        RunningBroker {
            broker,
            addrs,
            shutdown_tx,
            tasks,
            bg_tasks,
        },
        reload_fn,
    ))
}
