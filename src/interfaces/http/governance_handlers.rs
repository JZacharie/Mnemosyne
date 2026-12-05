use crate::domain::governance::{
    CreateDecisionRequest, CreateRuleRequest, DecisionReviewRequest, DecisionTransitionError,
    UpdateRuleRequest, UpsertActorRequest,
};
use crate::AppState;
use axum::{
    extract::{Path, Query, Request, State},
    http::{header::AUTHORIZATION, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
    Json, Router,
};
use serde::Deserialize;
use tracing::{error, warn};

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
pub struct RuleFilterQuery {
    pub status: Option<String>,
    pub rule_type: Option<String>,
}

#[derive(Deserialize)]
pub struct V1SearchQuery {
    pub q: Option<String>,
    #[serde(rename = "type")]
    pub search_type: Option<String>,
    pub limit: Option<usize>,
    pub repo: Option<String>,
    pub artifact_type: Option<String>,
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub fn is_production_env() -> bool {
    ["MNEMOSYNE_ENV", "APP_ENV", "RUST_ENV", "ENVIRONMENT"]
        .iter()
        .filter_map(|var| std::env::var(var).ok())
        .any(|val| {
            let v = val.trim().to_ascii_lowercase();
            v == "production" || v == "prod"
        })
}

/// Verifies `Authorization: Bearer <key>` against `expected_key`.
/// In production (`is_production = true`), fails closed even when `expected_key` is unset or empty.
/// In non-production dev/test mode, permits requests when `expected_key` is `None` or empty.
pub fn verify_bearer_token_with_mode(
    auth_header: Option<&str>,
    expected_key: Option<&str>,
    is_production: bool,
) -> bool {
    let Some(expected) = expected_key.map(str::trim).filter(|k| !k.is_empty()) else {
        return !is_production;
    };

    let Some(header_val) = auth_header else {
        return false;
    };

    header_val
        .strip_prefix("Bearer ")
        .map(|token| constant_time_eq(token.trim().as_bytes(), expected.as_bytes()))
        .unwrap_or(false)
}

/// Verifies `Authorization: Bearer <key>` against `expected_key`.
/// When `expected_key` is `None` or empty (dev/test fallback), permits all requests.
pub fn verify_bearer_token(auth_header: Option<&str>, expected_key: Option<&str>) -> bool {
    verify_bearer_token_with_mode(auth_header, expected_key, false)
}

pub async fn amaraki_auth_middleware(req: Request, next: Next) -> Response {
    let expected_key = std::env::var("AMARAKI_API_KEY").ok();
    let is_prod = is_production_env();
    let auth_header = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok());

    if !verify_bearer_token_with_mode(auth_header, expected_key.as_deref(), is_prod) {
        if is_prod
            && expected_key
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .is_empty()
        {
            warn!("amaraki_auth_middleware rejected request in production: AMARAKI_API_KEY is not configured (fail-closed)");
        }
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
        .route(
            "/api/v1/actors/by-name/{name}",
            get(get_actor_by_name_handler),
        )
        .route("/api/v1/actors/{id}", get(get_actor_handler))
        .route(
            "/api/v1/rules",
            post(create_rule_handler).get(list_rules_handler),
        )
        .route("/api/v1/rules/{id}", patch(update_rule_handler))
        .route("/api/v1/capabilities", get(list_capabilities_handler))
        .route("/api/v1/capabilities/sync", post(sync_capabilities_handler))
        .route(
            "/api/v1/decisions",
            post(create_decision_handler).get(list_decisions_handler),
        )
        .route(
            "/api/v1/decisions/{id}/approve",
            post(approve_decision_handler),
        )
        .route(
            "/api/v1/decisions/{id}/reject",
            post(reject_decision_handler),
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
    Path(id_or_name): Path<String>,
) -> impl IntoResponse {
    let res = if let Ok(id) = id_or_name.parse::<i64>() {
        state.governance_use_case.get_actor(id).await
    } else {
        state
            .governance_use_case
            .get_actor_by_name(&id_or_name)
            .await
    };

    match res {
        Ok(Some(actor)) => Json(actor).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Actor not found" })),
        )
            .into_response(),
        Err(e) => {
            error!("Failed to get operational actor '{}': {}", id_or_name, e);
            internal_error(e.to_string())
        }
    }
}

pub async fn get_actor_by_name_handler(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> impl IntoResponse {
    match state.governance_use_case.get_actor_by_name(&name).await {
        Ok(Some(actor)) => Json(actor).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Actor not found" })),
        )
            .into_response(),
        Err(e) => {
            error!("Failed to get operational actor by name '{}': {}", name, e);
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

pub async fn list_rules_handler(
    State(state): State<AppState>,
    Query(query): Query<RuleFilterQuery>,
) -> impl IntoResponse {
    match state
        .governance_use_case
        .list_rules(query.status, query.rule_type)
        .await
    {
        Ok(rules) => Json(rules).into_response(),
        Err(e) => {
            error!("Failed to list business rules: {}", e);
            internal_error(e.to_string())
        }
    }
}

pub async fn update_rule_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Json(payload): Json<UpdateRuleRequest>,
) -> impl IntoResponse {
    if let Err(e) = payload.validate() {
        return bad_request(e.to_string());
    }

    match state.governance_use_case.update_rule(id, payload).await {
        Ok(Some(rule)) => Json(rule).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Rule not found" })),
        )
            .into_response(),
        Err(e) => {
            error!("Failed to update business rule {}: {}", id, e);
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

fn handle_decision_transition_result(
    id: i64,
    action: &str,
    result: anyhow::Result<
        std::result::Result<crate::domain::governance::EvolutionDecision, DecisionTransitionError>,
    >,
) -> Response {
    match result {
        Ok(Ok(decision)) => Json(decision).into_response(),
        Ok(Err(DecisionTransitionError::NotFound)) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Decision not found" })),
        )
            .into_response(),
        Ok(Err(DecisionTransitionError::InvalidState(current))) => (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": format!("Decision {} cannot be {} from status '{}'", id, action, current)
            })),
        )
            .into_response(),
        Err(e) => {
            error!("Failed to {} evolution decision {}: {}", action, id, e);
            internal_error(e.to_string())
        }
    }
}

pub async fn approve_decision_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Json(payload): Json<DecisionReviewRequest>,
) -> impl IntoResponse {
    if let Err(e) = payload.validate() {
        return bad_request(e.to_string());
    }

    let res = state
        .governance_use_case
        .approve_decision(id, payload)
        .await;
    handle_decision_transition_result(id, "approved", res)
}

pub async fn reject_decision_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Json(payload): Json<DecisionReviewRequest>,
) -> impl IntoResponse {
    if let Err(e) = payload.validate() {
        return bad_request(e.to_string());
    }

    let res = state.governance_use_case.reject_decision(id, payload).await;
    handle_decision_transition_result(id, "rejected", res)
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
        "codebase" => {
            if q.trim().is_empty() {
                return bad_request("query 'q' cannot be empty for codebase search".to_string());
            }
            if let Some(ref at) = query.artifact_type {
                let trimmed = at.trim();
                if !trimmed.is_empty()
                    && !crate::domain::codebase::VALID_ARTIFACT_TYPES.contains(&trimmed)
                {
                    return bad_request(format!(
                        "Invalid artifact_type '{}': expected one of [{}]",
                        trimmed,
                        crate::domain::codebase::VALID_ARTIFACT_TYPES.join(", ")
                    ));
                }
            }
            let start = std::time::Instant::now();
            match state
                .codebase_use_case
                .search(&q, query.repo.clone(), query.artifact_type.clone(), limit)
                .await
            {
                Ok(results) => Json(serde_json::json!({
                    "type": "codebase",
                    "collection": crate::domain::codebase::CODEBASE_CONTEXT_COLLECTION,
                    "query": q,
                    "repo": query.repo,
                    "artifact_type": query.artifact_type,
                    "duration_ms": start.elapsed().as_millis(),
                    "results": results
                }))
                .into_response(),
                Err(e) => {
                    error!("Failed codebase search: {}", e);
                    internal_error(e.to_string())
                }
            }
        }
        other => bad_request(format!(
            "Unsupported search type '{}': expected 'capabilities' or 'codebase'",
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

    #[test]
    fn test_verify_bearer_token_fail_closed_in_production() {
        assert!(!verify_bearer_token_with_mode(None, None, true));
        assert!(!verify_bearer_token_with_mode(
            Some("Bearer anything"),
            Some(""),
            true
        ));
        assert!(verify_bearer_token_with_mode(
            Some("Bearer prod-secret"),
            Some("prod-secret"),
            true
        ));
        assert!(!verify_bearer_token_with_mode(
            Some("Bearer wrong"),
            Some("prod-secret"),
            true
        ));
    }
}
