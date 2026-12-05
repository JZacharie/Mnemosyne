use crate::domain::codebase::IngestCodebaseRequest;
use crate::interfaces::http::governance_handlers::amaraki_auth_middleware;
use crate::AppState;
use axum::{
    extract::State,
    http::StatusCode,
    middleware,
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use tracing::error;

pub fn codebase_routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/codebase/ingest", post(ingest_codebase_handler))
        .layer(middleware::from_fn(amaraki_auth_middleware))
}

fn bad_request(msg: String) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "error": msg })),
    )
        .into_response()
}

fn internal_error(msg: String) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(serde_json::json!({ "error": msg })),
    )
        .into_response()
}

pub async fn ingest_codebase_handler(
    State(state): State<AppState>,
    Json(payload): Json<IngestCodebaseRequest>,
) -> impl IntoResponse {
    if let Err(e) = payload.validate() {
        return bad_request(e.to_string());
    }

    match state.codebase_use_case.ingest(payload).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => {
            error!("Failed to ingest codebase context: {}", e);
            internal_error(e.to_string())
        }
    }
}
