use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{debug, info};

use crate::broker::BrokerState;

/// Runs the plain TCP MQTT listener accept loop until `shutdown` fires.
pub async fn serve_tcp(
    listener: TcpListener,
    broker: Arc<BrokerState>,
    mut shutdown: watch::Receiver<bool>,
) {
    let local_addr = listener.local_addr().ok();
    info!(addr = ?local_addr, "TCP MQTT listener started");

    loop {
        tokio::select! {
            res = listener.accept() => {
                match res {
                    Ok((stream, peer_addr)) => {
                        let _ = stream.set_nodelay(true);
                        let state = Arc::clone(&broker);
                        tokio::spawn(async move {
                            state.handle_connection(stream, peer_addr, None, "tcp").await;
                        });
                    }
                    Err(e) => {
                        debug!(error = %e, "TCP accept error");
                    }
                }
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    info!(addr = ?local_addr, "TCP MQTT listener stopping");
                    break;
                }
            }
        }
    }
}
