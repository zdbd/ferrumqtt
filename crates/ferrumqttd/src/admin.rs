use std::sync::Arc;

use axum::{
    extract::{Path, Query, State},
    http::{header, StatusCode},
    response::IntoResponse,
    routing::{delete, get, post},
    Json, Router,
};
use ferrumqtt_codec::{validate_topic_name, PublishProperties, QoS};
use ferrumqtt_core::BrokerState;
use ferrumqtt_storage::now_unix_ms;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::info;

pub type ReloadCallback = Arc<dyn Fn() -> anyhow::Result<String> + Send + Sync>;

const WEB_INDEX_HTML: &str = include_str!("../web/index.html");
const WEB_STYLES_CSS: &str = include_str!("../web/styles.css");
const WEB_APP_JS: &str = include_str!("../web/app.js");
const WEB_FAVICON_SVG: &str = include_str!("../web/favicon.svg");

#[derive(Debug, Clone, Default, Serialize)]
pub struct ListenersInfo {
    pub tcp: Option<String>,
    pub tls: Option<String>,
    pub ws: Option<String>,
    pub admin: Option<String>,
}

#[derive(Clone)]
pub struct AdminAppState {
    pub broker: Arc<BrokerState>,
    pub reload_fn: ReloadCallback,
    pub listeners: ListenersInfo,
}

#[derive(Debug, Deserialize)]
pub struct KickQuery {
    #[serde(default)]
    pub clean: bool,
}

#[derive(Debug, Deserialize)]
pub struct PublishRequest {
    pub topic: String,
    #[serde(default)]
    pub payload: String,
    #[serde(default)]
    pub qos: u8,
    #[serde(default)]
    pub retain: bool,
    pub expiry_secs: Option<u32>,
    pub content_type: Option<String>,
}

pub fn build_admin_router(state: AdminAppState) -> Router {
    Router::new()
        .route("/", get(serve_index))
        .route("/index.html", get(serve_index))
        .route("/assets/styles.css", get(serve_styles))
        .route("/assets/app.js", get(serve_app_js))
        .route("/favicon.svg", get(serve_favicon))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(prometheus_metrics))
        .route("/api/v1/stats", get(stats))
        .route("/api/v1/listeners", get(get_listeners))
        .route("/api/v1/clients", get(list_clients))
        .route("/api/v1/clients/:client_id", delete(kick_client))
        .route("/api/v1/subscriptions", get(list_subscriptions))
        .route("/api/v1/retained", get(list_retained))
        .route("/api/v1/retained/*topic", delete(delete_retained))
        .route("/api/v1/publish", post(publish_from_admin))
        .route("/api/v1/reload", post(reload))
        .with_state(state)
}

async fn serve_index() -> impl IntoResponse {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        WEB_INDEX_HTML,
    )
}

async fn serve_styles() -> impl IntoResponse {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/css; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        WEB_STYLES_CSS,
    )
}

async fn serve_app_js() -> impl IntoResponse {
    (
        StatusCode::OK,
        [
            (
                header::CONTENT_TYPE,
                "application/javascript; charset=utf-8",
            ),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        WEB_APP_JS,
    )
}

async fn serve_favicon() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "image/svg+xml")],
        WEB_FAVICON_SVG,
    )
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

async fn get_listeners(State(state): State<AdminAppState>) -> impl IntoResponse {
    Json(state.listeners.clone())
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

async fn publish_from_admin(
    State(state): State<AdminAppState>,
    Json(req): Json<PublishRequest>,
) -> impl IntoResponse {
    if req.topic.starts_with("$SYS/") {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "published": false,
                "error": "cannot publish to internal $SYS/ topics"
            })),
        );
    }
    if let Err(e) = validate_topic_name(&req.topic) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "published": false, "error": e.to_string() })),
        );
    }
    let qos = match QoS::from_u8(req.qos) {
        Ok(q) if req.qos <= state.broker.options.max_qos => q,
        Ok(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "published": false,
                    "error": format!("qos {} exceeds broker max_qos {}", req.qos, state.broker.options.max_qos)
                })),
            );
        }
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "published": false, "error": e.to_string() })),
            );
        }
    };

    let props = PublishProperties {
        payload_format_indicator: Some(1),
        message_expiry_interval: req.expiry_secs,
        content_type: req.content_type.filter(|s| !s.trim().is_empty()),
        ..Default::default()
    };
    state.broker.publish_message(
        None,
        req.topic.clone(),
        axum::body::Bytes::from(req.payload),
        qos,
        req.retain,
        props,
        now_unix_ms(),
    );
    (
        StatusCode::OK,
        Json(json!({ "published": true, "topic": req.topic })),
    )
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
    info!(addr = ?local_addr, "HTTP Admin API & Web Console listener started");
    let app = build_admin_router(state);
    let _ = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown.changed().await;
            info!(addr = ?local_addr, "HTTP Admin API listener stopping");
        })
        .await;
}
