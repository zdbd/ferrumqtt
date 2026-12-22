use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;
use tracing::{debug, info};
use x509_parser::prelude::*;

use crate::broker::BrokerState;

/// Builds a `rustls::ServerConfig` supporting TLS 1.2/1.3 and optional mTLS client verification.
pub fn build_tls_config(
    cert_path: &Path,
    key_path: &Path,
    ca_path: Option<&Path>,
    require_client_cert: bool,
) -> Result<Arc<ServerConfig>> {
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());

    let certs = load_certs(cert_path)
        .with_context(|| format!("failed to load TLS cert {}", cert_path.display()))?;
    let key = load_private_key(key_path)
        .with_context(|| format!("failed to load TLS key {}", key_path.display()))?;

    let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .context("failed to set TLS protocol versions")?;
    let config = if let Some(ca) = ca_path {
        let ca_certs =
            load_certs(ca).with_context(|| format!("failed to load CA cert {}", ca.display()))?;
        let mut roots = RootCertStore::empty();
        for c in ca_certs {
            roots
                .add(c)
                .context("failed to add CA cert to root store")?;
        }
        let verifier = if require_client_cert {
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .context("failed to build mTLS verifier")?
        } else {
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .allow_unauthenticated()
                .build()
                .context("failed to build optional mTLS verifier")?
        };
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .context("failed to build TLS server config with client auth")?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .context("failed to build TLS server config")?
    };

    Ok(Arc::new(config))
}

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    let certs: Vec<CertificateDer<'static>> =
        rustls_pemfile::certs(&mut reader).collect::<std::result::Result<Vec<_>, _>>()?;
    if certs.is_empty() {
        anyhow::bail!("no certificates found in {}", path.display());
    }
    Ok(certs)
}

fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    let key = rustls_pemfile::private_key(&mut reader)?
        .ok_or_else(|| anyhow::anyhow!("no private key found in {}", path.display()))?;
    Ok(key)
}

fn extract_client_cn(certs: &[CertificateDer<'_>]) -> Option<String> {
    let leaf = certs.first()?;
    let (_, parsed) = parse_x509_certificate(leaf.as_ref()).ok()?;
    let cn = parsed.subject().iter_common_name().next()?;
    cn.as_str().ok().map(|s| s.to_owned())
}

/// Runs the TLS / mTLS MQTT listener accept loop until `shutdown` fires.
pub async fn serve_tls(
    listener: TcpListener,
    tls_config: Arc<ServerConfig>,
    broker: Arc<BrokerState>,
    mut shutdown: watch::Receiver<bool>,
) {
    let acceptor = TlsAcceptor::from(tls_config);
    let local_addr = listener.local_addr().ok();
    info!(addr = ?local_addr, "TLS MQTT listener started");

    loop {
        tokio::select! {
            res = listener.accept() => {
                match res {
                    Ok((tcp_stream, peer_addr)) => {
                        let _ = tcp_stream.set_nodelay(true);
                        let acc = acceptor.clone();
                        let state = Arc::clone(&broker);
                        tokio::spawn(async move {
                            match acc.accept(tcp_stream).await {
                                Ok(tls_stream) => {
                                    let cert_cn = tls_stream
                                        .get_ref()
                                        .1
                                        .peer_certificates()
                                        .and_then(extract_client_cn);
                                    state
                                        .handle_connection(tls_stream, peer_addr, cert_cn, "tls")
                                        .await;
                                }
                                Err(e) => {
                                    debug!(%peer_addr, error = %e, "TLS handshake failed");
                                }
                            }
                        });
                    }
                    Err(e) => {
                        debug!(error = %e, "TLS accept error");
                    }
                }
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    info!(addr = ?local_addr, "TLS MQTT listener stopping");
                    break;
                }
            }
        }
    }
}
