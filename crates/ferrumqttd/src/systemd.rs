use std::os::unix::net::UnixDatagram;
use std::path::Path;
use std::time::Duration;

use tokio::sync::watch;
use tracing::{debug, trace};

/// Sends a systemd `sd_notify` state message over `$NOTIFY_SOCKET`.
/// Supports both filesystem Unix socket paths and Linux abstract sockets (`@...`).
pub fn notify(state: &str) -> bool {
    let Ok(socket_addr) = std::env::var("NOTIFY_SOCKET") else {
        return false;
    };
    if socket_addr.is_empty() {
        return false;
    }

    let Ok(sock) = UnixDatagram::unbound() else {
        return false;
    };

    let res = if let Some(abstract_name) = socket_addr.strip_prefix('@') {
        #[cfg(target_os = "linux")]
        {
            use std::os::linux::net::SocketAddrExt;
            use std::os::unix::net::SocketAddr;
            match SocketAddr::from_abstract_name(abstract_name.as_bytes()) {
                Ok(addr) => sock.send_to_addr(state.as_bytes(), &addr),
                Err(_) => return false,
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = abstract_name;
            return false;
        }
    } else {
        sock.send_to(state.as_bytes(), Path::new(&socket_addr))
    };

    match res {
        Ok(_) => {
            trace!(state, "sent systemd sd_notify");
            true
        }
        Err(e) => {
            debug!(state, error = %e, "failed to send systemd sd_notify");
            false
        }
    }
}

pub fn notify_ready() {
    notify("READY=1");
}

pub fn notify_reloading() {
    notify("RELOADING=1");
}

pub fn notify_stopping() {
    notify("STOPPING=1");
}

pub fn notify_status(msg: &str) {
    notify(&format!("STATUS={msg}"));
}

/// Spawns a background watchdog loop sending `WATCHDOG=1` when `WATCHDOG_USEC` is set by systemd.
pub fn spawn_watchdog_if_configured(
    mut shutdown: watch::Receiver<bool>,
) -> Option<tokio::task::JoinHandle<()>> {
    let usec: u64 = std::env::var("WATCHDOG_USEC").ok()?.parse().ok()?;
    if usec == 0 {
        return None;
    }
    let interval_dur = Duration::from_micros((usec / 2).max(100_000));
    debug!(?interval_dur, "starting systemd watchdog task");

    Some(tokio::spawn(async move {
        let mut interval = tokio::time::interval(interval_dur);
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    notify("WATCHDOG=1");
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    }))
}
