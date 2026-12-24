use crate::domain::acl::{AclContext, MemoryTier};
use crate::AppState;
use axum::{extract::State, response::IntoResponse, Extension, Json};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use tracing::{error, warn};
use uuid::Uuid;

#[derive(Deserialize)]
pub struct QueryRequest {
    pub query: String,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Serialize)]
pub struct QueryResponse {
    pub results: Vec<QueryResult>,
    pub acl_scope: String,
    pub tenant_id: String,
}

#[derive(Serialize)]
pub struct QueryResult {
    pub content: String,
    pub source: String,
    pub source_path: String,
    pub score: f32,
}

pub async fn search_handler(
    State(state): State<AppState>,
    Extension(acl): Extension<AclContext>,
    Json(payload): Json<QueryRequest>,
) -> impl IntoResponse {
    let start = std::time::Instant::now();

    let limit = payload.limit.unwrap_or(5).clamp(1, 50);
    let acl_scope = acl.acl_hash();

    let (response, results_count) = match state
        .retrieval_use_case
        .execute_with_acl(&payload.query, &state.collection_name, limit, &acl)
        .await
    {
        Ok(chunks) => {
            let results: Vec<QueryResult> = chunks
                .into_iter()
                .map(|c| QueryResult {
                    content: c.content,
                    source: c.metadata.file_name,
                    source_path: c.metadata.source_path,
                    score: c.score.unwrap_or(0.0),
                })
                .collect();
            let count = results.len() as i32;
            (
                Json(QueryResponse {
                    results,
                    acl_scope,
                    tenant_id: acl.tenant_id.clone(),
                })
                .into_response(),
                count,
            )
        }
        Err(e) => {
            error!("Search error: {}", e);
            (
                (
                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({"error": e.to_string()})),
                )
                    .into_response(),
                0,
            )
        }
    };

    let duration_ms = start.elapsed().as_millis() as i32;
    let _ = state
        .pipeline_repo
        .log_search(Uuid::new_v4(), &payload.query, results_count, duration_ms)
        .await;
    if let Err(err) = state
        .memory_audit_repo
        .log_memory_event(
            &acl,
            "read",
            MemoryTier::Semantic,
            results_count,
            Some(duration_ms),
        )
        .await
    {
        warn!("Failed to log memory_audit_log read event: {}", err);
    }

    response
}

pub async fn ollama_generate_proxy_handler(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    body_bytes: axum::body::Bytes,
) -> impl IntoResponse {
    let client = reqwest::Client::new();
    let url = format!("{}/api/generate", state.ollama_url.trim_end_matches('/'));

    let mut req_builder = client.post(&url).body(body_bytes);

    if let Some(ct) = headers.get(axum::http::header::CONTENT_TYPE) {
        req_builder = req_builder.header(axum::http::header::CONTENT_TYPE, ct);
    }

    match req_builder.send().await {
        Ok(res) => {
            let status = axum::http::StatusCode::from_u16(res.status().as_u16())
                .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR);
            let mut res_headers = axum::http::HeaderMap::new();
            if let Some(ct) = res.headers().get(reqwest::header::CONTENT_TYPE) {
                if let Ok(val) = axum::http::HeaderValue::from_bytes(ct.as_bytes()) {
                    res_headers.insert(axum::http::header::CONTENT_TYPE, val);
                }
            }

            let stream = res
                .bytes_stream()
                .map(|chunk| chunk.map_err(std::io::Error::other));

            (status, res_headers, axum::body::Body::from_stream(stream)).into_response()
        }
        Err(e) => (
            axum::http::StatusCode::BAD_GATEWAY,
            format!("Ollama proxy error: {}", e),
        )
            .into_response(),
    }
}
