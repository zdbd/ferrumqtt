use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use ferrumqttd::config::BrokerConfig;
use ferrumqttd::{start_broker, systemd};
use tokio::signal::unix::{signal, SignalKind};
use tracing::{error, info, warn};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{fmt, reload, EnvFilter, Registry};

#[derive(Debug, Parser)]
#[command(
    name = "ferrumqttd",
    version,
    about = "Production-grade Linux MQTT Broker in Rust"
)]
struct Cli {
    /// Path to TOML configuration file
    #[arg(short, long)]
    config: Option<PathBuf>,

    /// Override TCP listen address (e.g. 127.0.0.1:1883)
    #[arg(long)]
    listen: Option<String>,

    /// Override HTTP Admin API listen address (e.g. 127.0.0.1:9090)
    #[arg(long)]
    admin_listen: Option<String>,

    /// Override data directory for WAL storage
    #[arg(long)]
    data_dir: Option<PathBuf>,

    /// Override log level (trace, debug, info, warn, error)
    #[arg(long)]
    log_level: Option<String>,
}

fn init_logging(level: &str, format: &str) -> Result<reload::Handle<EnvFilter, Registry>> {
    let filter = EnvFilter::try_new(level)
        .or_else(|_| EnvFilter::try_from_default_env())
        .unwrap_or_else(|_| EnvFilter::new("info"));
    let (filter_layer, reload_handle) = reload::Layer::new(filter);

    if format == "json" {
        tracing_subscriber::registry()
            .with(filter_layer)
            .with(fmt::layer().json().with_target(true))
            .try_init()
            .ok();
    } else {
        tracing_subscriber::registry()
            .with(filter_layer)
            .with(fmt::layer().with_target(false))
            .try_init()
            .ok();
    }
    Ok(reload_handle)
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let mut cfg = if let Some(path) = &cli.config {
        BrokerConfig::load_from_file(path)?
    } else {
        BrokerConfig::default()
    };

    if let Some(addr) = cli.listen {
        cfg.listeners.tcp.enabled = true;
        cfg.listeners.tcp.bind = addr;
    }
    if let Some(addr) = cli.admin_listen {
        cfg.listeners.http_admin.enabled = true;
        cfg.listeners.http_admin.bind = addr;
    }
    if let Some(dir) = cli.data_dir {
        cfg.storage.engine = "wal".into();
        cfg.storage.data_dir = dir;
    }
    if let Some(lvl) = cli.log_level {
        cfg.logging.level = lvl;
    }
    cfg.validate()?;

    let reload_handle = init_logging(&cfg.logging.level, &cfg.logging.format)?;

    // Write PID file if configured.
    let pid_file = cfg.server.pid_file.clone();
    if let Some(ref pf) = pid_file {
        if let Some(parent) = pf.parent() {
            std::fs::create_dir_all(parent).ok();
        }
        std::fs::write(pf, format!("{}\n", std::process::id()))
            .with_context(|| format!("failed to write PID file {}", pf.display()))?;
    }

    let log_hook: ferrumqttd::LogReloadHook = Arc::new(move |new_level| {
        let new_filter = EnvFilter::try_new(new_level)
            .with_context(|| format!("invalid log level '{new_level}'"))?;
        reload_handle
            .reload(new_filter)
            .map_err(|e| anyhow::anyhow!("failed to reload log filter: {e}"))?;
        Ok(())
    });

    let shutdown_timeout = Duration::from_secs(cfg.server.shutdown_timeout_secs);
    let node_name = cfg.server.node_name.clone();

    let (running, reload_fn) = start_broker(cfg, cli.config.clone(), Some(log_hook)).await?;
    info!(
        node = %node_name,
        tcp = ?running.addrs.tcp,
        tls = ?running.addrs.tls,
        ws = ?running.addrs.ws,
        admin = ?running.addrs.admin,
        "ferrumqttd is ready"
    );
    systemd::notify_status("Running");
    systemd::notify_ready();

    // Linux signal handling loop: SIGHUP reloads, SIGTERM/SIGINT gracefully shuts down.
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;
    let mut sighup = signal(SignalKind::hangup())?;

    loop {
        tokio::select! {
            _ = sighup.recv() => {
                info!("received SIGHUP, reloading configuration");
                match reload_fn() {
                    Ok(msg) => info!(detail = %msg, "configuration reloaded"),
                    Err(e) => error!(error = %e, "configuration reload failed"),
                }
            }
            _ = sigterm.recv() => {
                info!("received SIGTERM, shutting down gracefully");
                break;
            }
            _ = sigint.recv() => {
                info!("received SIGINT, shutting down gracefully");
                break;
            }
        }
    }

    systemd::notify_stopping();
    running.shutdown(shutdown_timeout).await;

    if let Some(ref pf) = pid_file {
        if let Err(e) = std::fs::remove_file(pf) {
            warn!(path = %pf.display(), error = %e, "failed to remove PID file");
        }
    }
    Ok(())
}
