use crate::domain::aidlc::{
    AuditFilter, CreateAuditEntryRequest, CreateUnitRequest, CreateWorkflowRequest,
    UpdateUnitRequest, UpdateWorkflowRequest,
};
use crate::interfaces::http::governance_handlers::amaraki_auth_middleware;
use crate::AppState;
use axum::{
    extract::{Path, Query, State},
    http::{header::CONTENT_TYPE, StatusCode},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, patch, post},
    Json, Router,
};
use serde::Deserialize;
use tracing::error;

#[derive(Deserialize)]
pub struct WorkflowFilterQuery {
    pub status: Option<String>,
    pub current_phase: Option<String>,
    pub target_repo: Option<String>,
}

#[derive(Deserialize)]
pub struct UnitFilterQuery {
    pub status: Option<String>,
}

#[derive(Deserialize)]
pub struct AuditFilterQuery {
    pub workflow_id: Option<i64>,
    pub unit_id: Option<i64>,
    pub actor_name: Option<String>,
    pub phase: Option<String>,
    pub event_type: Option<String>,
    pub trace_id: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Deserialize)]
pub struct ExportQuery {
    pub file: Option<String>,
}

pub fn aidlc_routes() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/workflows",
            post(create_workflow_handler).get(list_workflows_handler),
        )
        .route(
            "/api/v1/workflows/{id}",
            get(get_workflow_handler).patch(update_workflow_handler),
        )
        .route(
            "/api/v1/workflows/{id}/units",
            post(create_unit_handler).get(list_units_handler),
        )
        .route(
            "/api/v1/workflows/{id}/units/{unit_id}",
            patch(update_unit_handler),
        )
        .route(
            "/api/v1/workflows/{id}/export",
            get(export_workflow_markdown_handler),
        )
        .route(
            "/api/v1/audit",
            post(append_audit_entry_handler).get(list_audit_entries_handler),
        )
        .layer(middleware::from_fn(amaraki_auth_middleware))
}

fn bad_request(msg: String) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "error": msg })),
    )
        .into_response()
}

fn not_found(msg: String) -> Response {
    (
        StatusCode::NOT_FOUND,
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

pub async fn create_workflow_handler(
    State(state): State<AppState>,
    Json(payload): Json<CreateWorkflowRequest>,
) -> impl IntoResponse {
    if let Err(e) = payload.validate() {
        return bad_request(e.to_string());
    }

    match state.aidlc_use_case.create_workflow(payload).await {
        Ok(workflow) => (StatusCode::CREATED, Json(workflow)).into_response(),
        Err(e) => {
            error!("Failed to create AI-DLC workflow: {}", e);
            internal_error(e.to_string())
        }
    }
}

pub async fn list_workflows_handler(
    State(state): State<AppState>,
    Query(query): Query<WorkflowFilterQuery>,
) -> impl IntoResponse {
    match state
        .aidlc_use_case
        .list_workflows(query.status, query.current_phase, query.target_repo)
        .await
    {
        Ok(workflows) => Json(workflows).into_response(),
        Err(e) => {
            error!("Failed to list AI-DLC workflows: {}", e);
            internal_error(e.to_string())
        }
    }
}

pub async fn get_workflow_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    match state.aidlc_use_case.get_workflow(id).await {
        Ok(Some(workflow)) => Json(workflow).into_response(),
        Ok(None) => not_found(format!("Workflow {} not found", id)),
        Err(e) => {
            error!("Failed to fetch AI-DLC workflow {}: {}", id, e);
            internal_error(e.to_string())
        }
    }
}

pub async fn update_workflow_handler(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Json(payload): Json<UpdateWorkflowRequest>,
) -> impl IntoResponse {
    if let Err(e) = payload.validate() {
        return bad_request(e.to_string());
    }

    match state.aidlc_use_case.update_workflow(id, payload).await {
        Ok(Some(workflow)) => Json(workflow).into_response(),
        Ok(None) => not_found(format!("Workflow {} not found", id)),
        Err(e) => {
            error!("Failed to update AI-DLC workflow {}: {}", id, e);
            internal_error(e.to_string())
        }
    }
}

pub async fn create_unit_handler(
    State(state): State<AppState>,
    Path(workflow_id): Path<i64>,
    Json(payload): Json<CreateUnitRequest>,
) -> impl IntoResponse {
    if let Err(e) = payload.validate() {
        return bad_request(e.to_string());
    }

    match state.aidlc_use_case.create_unit(workflow_id, payload).await {
        Ok(Some(unit)) => (StatusCode::CREATED, Json(unit)).into_response(),
        Ok(None) => not_found(format!("Workflow {} not found", workflow_id)),
        Err(e) => {
            error!(
                "Failed to create AI-DLC unit for workflow {}: {}",
                workflow_id, e
            );
            internal_error(e.to_string())
        }
    }
}

pub async fn list_units_handler(
    State(state): State<AppState>,
    Path(workflow_id): Path<i64>,
    Query(query): Query<UnitFilterQuery>,
) -> impl IntoResponse {
    match state
        .aidlc_use_case
        .list_units(workflow_id, query.status)
        .await
    {
        Ok(units) => Json(units).into_response(),
        Err(e) => {
            error!(
                "Failed to list AI-DLC units for workflow {}: {}",
                workflow_id, e
            );
            internal_error(e.to_string())
        }
    }
}

pub async fn update_unit_handler(
    State(state): State<AppState>,
    Path((workflow_id, unit_id)): Path<(i64, i64)>,
    Json(payload): Json<UpdateUnitRequest>,
) -> impl IntoResponse {
    if let Err(e) = payload.validate() {
        return bad_request(e.to_string());
    }

    match state
        .aidlc_use_case
        .update_unit(workflow_id, unit_id, payload)
        .await
    {
        Ok(Some(unit)) => Json(unit).into_response(),
        Ok(None) => not_found(format!(
            "Unit {} not found in workflow {}",
            unit_id, workflow_id
        )),
        Err(e) => {
            error!(
                "Failed to update AI-DLC unit {} in workflow {}: {}",
                unit_id, workflow_id, e
            );
            internal_error(e.to_string())
        }
    }
}

pub async fn append_audit_entry_handler(
    State(state): State<AppState>,
    Json(payload): Json<CreateAuditEntryRequest>,
) -> impl IntoResponse {
    if let Err(e) = payload.validate() {
        return bad_request(e.to_string());
    }

    match state.aidlc_use_case.append_audit_entry(payload).await {
        Ok(entry) => (StatusCode::CREATED, Json(entry)).into_response(),
        Err(e) => {
            error!("Failed to append AI-DLC audit entry: {}", e);
            internal_error(e.to_string())
        }
    }
}

pub async fn list_audit_entries_handler(
    State(state): State<AppState>,
    Query(query): Query<AuditFilterQuery>,
) -> impl IntoResponse {
    let filter = AuditFilter {
        workflow_id: query.workflow_id,
        unit_id: query.unit_id,
        actor_name: query.actor_name,
        phase: query.phase,
        event_type: query.event_type,
        trace_id: query.trace_id,
        limit: query.limit,
    };

    match state.aidlc_use_case.list_audit_entries(filter).await {
        Ok(entries) => Json(entries).into_response(),
        Err(e) => {
            error!("Failed to list AI-DLC audit entries: {}", e);
            internal_error(e.to_string())
        }
    }
}

pub async fn export_workflow_markdown_handler(
    State(state): State<AppState>,
    Path(workflow_id): Path<i64>,
    Query(query): Query<ExportQuery>,
) -> impl IntoResponse {
    match state.aidlc_use_case.export_markdown(workflow_id).await {
        Ok(Some(export)) => match query.file.as_deref() {
            Some("aidlc-state.md") => (
                StatusCode::OK,
                [(CONTENT_TYPE, "text/markdown; charset=utf-8")],
                export.aidlc_state_md,
            )
                .into_response(),
            Some("audit.md") => (
                StatusCode::OK,
                [(CONTENT_TYPE, "text/markdown; charset=utf-8")],
                export.audit_md,
            )
                .into_response(),
            Some(other) => bad_request(format!(
                "Invalid file '{}': expected 'aidlc-state.md' or 'audit.md'",
                other
            )),
            None => Json(export).into_response(),
        },
        Ok(None) => not_found(format!("Workflow {} not found", workflow_id)),
        Err(e) => {
            error!(
                "Failed to export AI-DLC markdown for workflow {}: {}",
                workflow_id, e
            );
            internal_error(e.to_string())
        }
    }
}
