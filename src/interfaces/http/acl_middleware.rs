use crate::domain::acl::{AclContext, AclError, MemoryTier};
use crate::AppState;
use axum::{
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;
use tracing::warn;

pub const HEADER_TENANT_ID: &str = "x-s9-tenant-id";
pub const HEADER_MISSION_ID: &str = "x-s9-mission-id";
pub const HEADER_ACL_ROLES: &str = "x-s9-acl-roles";
pub const HEADER_ACTOR_ID: &str = "x-s9-actor-id";
pub const HEADER_ALLOWED_DOMAINS: &str = "x-s9-allowed-domains";
pub const HEADER_ALLOWED_SCOPES: &str = "x-s9-allowed-scopes";

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// Extracts and strictly validates `AclContext` from Section 9 request headers.
/// Fail-closed: missing or unsafe headers return an explicit `AclError`.
pub fn extract_acl_context(headers: &HeaderMap) -> Result<AclContext, AclError> {
    AclContext::from_raw_headers(
        header_str(headers, HEADER_TENANT_ID),
        header_str(headers, HEADER_MISSION_ID),
        header_str(headers, HEADER_ACL_ROLES),
        header_str(headers, HEADER_ACTOR_ID),
        header_str(headers, HEADER_ALLOWED_DOMAINS),
        header_str(headers, HEADER_ALLOWED_SCOPES),
    )
}

fn infer_memory_tier(path: &str) -> MemoryTier {
    if path.contains("/episodic") {
        MemoryTier::Episodic
    } else if path.contains("/decisions") {
        MemoryTier::Decisional
    } else {
        MemoryTier::Semantic
    }
}

/// Mandatory Axum middleware enforcing `AclContext` on `/api/search`, `/api/v1/rag/*`,
/// `/api/v1/memories/*`, and `/api/graph/*`.
/// Rejects missing headers with `HTTP 401`, invalid/escalated headers with `HTTP 403`,
/// and records `action = 'acl_denied'` in `memory_audit_log`.
pub async fn require_acl_middleware(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    let headers = req.headers();
    match extract_acl_context(headers) {
        Ok(acl) => {
            req.extensions_mut().insert(acl);
            next.run(req).await
        }
        Err(err) => {
            let tenant = header_str(headers, HEADER_TENANT_ID).unwrap_or("unknown");
            let mission = header_str(headers, HEADER_MISSION_ID).unwrap_or("missing");
            let actor = header_str(headers, HEADER_ACTOR_ID).unwrap_or("anonymous");
            let tier = infer_memory_tier(req.uri().path());
            let reason = err.to_string();

            warn!(
                path = %req.uri().path(),
                tenant_id = %tenant,
                mission_id = %mission,
                actor_id = %actor,
                reason = %reason,
                "ACL denied request"
            );

            if let Err(audit_err) = state
                .memory_audit_repo
                .log_acl_denied(tenant, mission, actor, tier, &reason)
                .await
            {
                warn!("Failed to persist acl_denied audit event: {}", audit_err);
            }

            let status = if err.is_unauthenticated() {
                StatusCode::UNAUTHORIZED
            } else {
                StatusCode::FORBIDDEN
            };

            (
                status,
                Json(json!({
                    "error": reason,
                    "action": "acl_denied"
                })),
            )
                .into_response()
        }
    }
}
