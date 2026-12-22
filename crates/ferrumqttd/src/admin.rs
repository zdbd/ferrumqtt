use std::sync::Arc;

use axum::{
    extract::{Path, Query, State},
    http::{header, StatusCode},
    response::IntoResponse,
    routing::{delete, get, post},
    Json, Router,
};
use ferrumqtt_core::BrokerState;
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::info;

pub type ReloadCallback = Arc<dyn Fn() -> anyhow::Result<String> + Send + Sync>;

#[derive(Clone)]
pub struct AdminAppState {
    pub broker: Arc<BrokerState>,
    pub reload_fn: ReloadCallback,
}

#[derive(Debug, Deserialize)]
pub struct KickQuery {
    #[serde(default)]
    pub clean: bool,
}

pub fn build_admin_router(state: AdminAppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(prometheus_metrics))
        .route("/api/v1/stats", get(stats))
        .route("/api/v1/clients", get(list_clients))
        .route("/api/v1/clients/:client_id", delete(kick_client))
        .route("/api/v1/subscriptions", get(list_subscriptions))
        .route("/api/v1/retained", get(list_retained))
        .route("/api/v1/retained/*topic", delete(delete_retained))
        .route("/api/v1/reload", post(reload))
        .with_state(state)
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

async fn readyz(State(state): State<AdminAppState>) -> impl IntoResponse {
    if state.broker.is_draining() {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "ready": false })),
        )
    } else {
        (StatusCode::OK, Json(json!({ "ready": true })))
    }
}

async fn prometheus_metrics(State(state): State<AdminAppState>) -> impl IntoResponse {
    let body = state.broker.metrics.render_prometheus();
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}

async fn stats(State(state): State<AdminAppState>) -> impl IntoResponse {
    Json(state.broker.stats_snapshot())
}

async fn list_clients(State(state): State<AdminAppState>) -> impl IntoResponse {
    Json(state.broker.list_clients())
}

async fn kick_client(
    State(state): State<AdminAppState>,
    Path(client_id): Path<String>,
    Query(query): Query<KickQuery>,
) -> impl IntoResponse {
    if state.broker.kick_client(&client_id, query.clean) {
        (
            StatusCode::OK,
            Json(json!({ "kicked": true, "client_id": client_id, "clean": query.clean })),
        )
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "kicked": false, "error": "client not found" })),
        )
    }
}

async fn list_subscriptions(State(state): State<AdminAppState>) -> impl IntoResponse {
    Json(state.broker.list_subscriptions())
}

async fn list_retained(State(state): State<AdminAppState>) -> impl IntoResponse {
    Json(state.broker.list_retained())
}

async fn delete_retained(
    State(state): State<AdminAppState>,
    Path(topic): Path<String>,
) -> impl IntoResponse {
    let normalized = topic.trim_start_matches('/');
    if state.broker.delete_retained(normalized) {
        (
            StatusCode::OK,
            Json(json!({ "deleted": true, "topic": normalized })),
        )
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "deleted": false, "topic": normalized })),
        )
    }
}

async fn reload(State(state): State<AdminAppState>) -> impl IntoResponse {
    match (state.reload_fn)() {
        Ok(msg) => (
            StatusCode::OK,
            Json(json!({ "reloaded": true, "message": msg })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "reloaded": false, "error": e.to_string() })),
        ),
    }
}

pub async fn serve_admin(
    listener: TcpListener,
    state: AdminAppState,
    mut shutdown: watch::Receiver<bool>,
) {
    let local_addr = listener.local_addr().ok();
    info!(addr = ?local_addr, "HTTP Admin API listener started");
    let app = build_admin_router(state);
    let _ = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown.changed().await;
            info!(addr = ?local_addr, "HTTP Admin API listener stopping");
        })
        .await;
}
