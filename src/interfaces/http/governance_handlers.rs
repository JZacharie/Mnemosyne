use crate::domain::governance::{CreateDecisionRequest, CreateRuleRequest, UpsertActorRequest};
use crate::AppState;
use axum::{
    extract::{Path, Query, Request, State},
    http::{header::AUTHORIZATION, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use tracing::error;

#[derive(Deserialize)]
pub struct ActorFilterQuery {
    pub status: Option<String>,
    pub actor_type: Option<String>,
}

#[derive(Deserialize)]
pub struct CapabilityFilterQuery {
    pub actor_id: Option<i64>,
}

#[derive(Deserialize)]
pub struct DecisionFilterQuery {
    pub actor_id: Option<i64>,
    pub wave: Option<String>,
}

#[derive(Deserialize)]
pub struct V1SearchQuery {
    pub q: Option<String>,
    #[serde(rename = "type")]
    pub search_type: Option<String>,
    pub limit: Option<usize>,
}

/// Verifies `Authorization: Bearer <key>` against `expected_key`.
/// When `expected_key` is `None` or empty (dev/test fallback), permits all requests.
pub fn verify_bearer_token(auth_header: Option<&str>, expected_key: Option<&str>) -> bool {
    let Some(expected) = expected_key.filter(|k| !k.is_empty()) else {
        return true;
    };

    let Some(header_val) = auth_header else {
        return false;
    };

    header_val
        .strip_prefix("Bearer ")
        .map(|token| token.trim() == expected)
        .unwrap_or(false)
}

pub async fn amaraki_auth_middleware(req: Request, next: Next) -> Response {
    let expected_key = std::env::var("AMARAKI_API_KEY").ok();
    let auth_header = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok());

    if !verify_bearer_token(auth_header, expected_key.as_deref()) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({ "error": "Unauthorized: invalid or missing Bearer token" })),
        )
            .into_response();
    }

    next.run(req).await
}

pub fn governance_routes() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/actors",
            post(upsert_actor_handler).get(list_actors_handler),
        )
        .route("/api/v1/actors/{id}", get(get_actor_handler))
        .route("/api/v1/rules", post(create_rule_handler))
        .route("/api/v1/capabilities", get(list_capabilities_handler))
        .route("/api/v1/capabilities/sync", post(sync_capabilities_handler))
        .route(
            "/api/v1/decisions",
            post(create_decision_handler).get(list_decisions_handler),
        )
        .route("/api/v1/search", get(v1_search_handler))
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

pub async fn upsert_actor_handler(
    State(state): State<AppState>,
    Json(payload): Json<UpsertActorRequest>,
) -> impl IntoResponse {
    if let Err(e) = payload.validate() {
        return bad_request(e.to_string());
    }

    match state.governance_use_case.upsert_actor(payload).await {
        Ok(actor) => (StatusCode::OK, Json(actor)).into_response(),
        Err(e) => {
            error!("Failed to upsert operational actor: {}", e);
            internal_error(e.to_string())
        }
    }
}

pub async fn list_actors_handler(
    State(state): State<AppState>,
    Query(query): Query<ActorFilterQuery>,
) -> impl IntoResponse {
    match state
        .governance_use_case
        .list_actors(query.status, query.actor_type)
        .await
    {
        Ok(actors) => Json(actors).into_response(),
        Err(e) => {
            error!("Failed to list operational actors: {}", e);
            internal_error(e.to_string())
        }
    }
}

pub async fn get_actor_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    match state.governance_use_case.get_actor(id).await {
        Ok(Some(actor)) => Json(actor).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Actor not found" })),
        )
            .into_response(),
        Err(e) => {
            error!("Failed to get operational actor {}: {}", id, e);
            internal_error(e.to_string())
        }
    }
}

pub async fn create_rule_handler(
    State(state): State<AppState>,
    Json(payload): Json<CreateRuleRequest>,
) -> impl IntoResponse {
    if let Err(e) = payload.validate() {
        return bad_request(e.to_string());
    }

    match state.governance_use_case.create_rule(payload).await {
        Ok(rule) => (StatusCode::CREATED, Json(rule)).into_response(),
        Err(e) => {
            error!("Failed to create business rule: {}", e);
            internal_error(e.to_string())
        }
    }
}

pub async fn list_capabilities_handler(
    State(state): State<AppState>,
    Query(query): Query<CapabilityFilterQuery>,
) -> impl IntoResponse {
    match state
        .governance_use_case
        .list_capabilities(query.actor_id)
        .await
    {
        Ok(caps) => Json(caps).into_response(),
        Err(e) => {
            error!("Failed to list functional capabilities: {}", e);
            internal_error(e.to_string())
        }
    }
}

pub async fn create_decision_handler(
    State(state): State<AppState>,
    Json(payload): Json<CreateDecisionRequest>,
) -> impl IntoResponse {
    if let Err(e) = payload.validate() {
        return bad_request(e.to_string());
    }

    match state.governance_use_case.create_decision(payload).await {
        Ok(decision) => (StatusCode::CREATED, Json(decision)).into_response(),
        Err(e) => {
            error!("Failed to create evolution decision: {}", e);
            internal_error(e.to_string())
        }
    }
}

pub async fn list_decisions_handler(
    State(state): State<AppState>,
    Query(query): Query<DecisionFilterQuery>,
) -> impl IntoResponse {
    match state
        .governance_use_case
        .list_decisions(query.actor_id, query.wave)
        .await
    {
        Ok(decisions) => Json(decisions).into_response(),
        Err(e) => {
            error!("Failed to list evolution decisions: {}", e);
            internal_error(e.to_string())
        }
    }
}

pub async fn sync_capabilities_handler(State(state): State<AppState>) -> impl IntoResponse {
    match state.governance_use_case.sync_all_capabilities().await {
        Ok(synced) => Json(serde_json::json!({
            "status": "synced",
            "capabilities_synced": synced
        }))
        .into_response(),
        Err(e) => {
            error!("Failed to sync capabilities to Qdrant: {}", e);
            internal_error(e.to_string())
        }
    }
}

pub async fn v1_search_handler(
    State(state): State<AppState>,
    Query(query): Query<V1SearchQuery>,
) -> impl IntoResponse {
    let q = query.q.unwrap_or_default();
    let search_type = query.search_type.as_deref().unwrap_or("capabilities");
    let limit = query.limit.unwrap_or(5);

    match search_type {
        "capabilities" => match state
            .governance_use_case
            .search_capabilities(&q, limit)
            .await
        {
            Ok(results) => Json(serde_json::json!({
                "type": "capabilities",
                "query": q,
                "results": results
            }))
            .into_response(),
            Err(e) => {
                error!("Failed capability search: {}", e);
                internal_error(e.to_string())
            }
        },
        other => bad_request(format!(
            "Unsupported search type '{}': expected 'capabilities'",
            other
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_verify_bearer_token_permissive_when_unset() {
        assert!(verify_bearer_token(None, None));
        assert!(verify_bearer_token(Some("Bearer anything"), Some("")));
    }

    #[test]
    fn test_verify_bearer_token_enforced_when_set() {
        assert!(verify_bearer_token(
            Some("Bearer secret-key-123"),
            Some("secret-key-123")
        ));
        assert!(!verify_bearer_token(None, Some("secret-key-123")));
        assert!(!verify_bearer_token(
            Some("Bearer wrong-key"),
            Some("secret-key-123")
        ));
        assert!(!verify_bearer_token(
            Some("Basic secret-key-123"),
            Some("secret-key-123")
        ));
    }
}
