use crate::domain::talent::{
    compute_updated_proficiency_score, resolve_execution_namespace, Competency,
    CreateMissionContractRequest, EvaluateCompetencyRequest, MissionContract, RankedActorMatch,
    UpdateMissionContractRequest, UpsertCompetencyRequest, UpsertSkillRequest, VersionedSkill,
};
use crate::interfaces::http::governance_handlers::amaraki_auth_middleware;
use crate::AppState;
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    middleware,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use sqlx::{postgres::PgRow, Row};
use tracing::error;

#[derive(Deserialize)]
pub struct SkillFilterQuery {
    pub kind: Option<String>,
    pub status: Option<String>,
}

#[derive(Deserialize)]
pub struct ContractFilterQuery {
    pub status: Option<String>,
    pub sensitivity_level: Option<String>,
}

fn row_to_competency(row: PgRow) -> Competency {
    Competency {
        id: row.get("id"),
        slug: row.get("slug"),
        name: row.get("name"),
        domain: row.get("domain"),
        description: row.get("description"),
        default_sensitivity_level: row.get("default_sensitivity_level"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

fn row_to_skill(row: PgRow) -> VersionedSkill {
    VersionedSkill {
        id: row.get("id"),
        slug: row.get("slug"),
        version: row.get("version"),
        kind: row.get("kind"),
        name: row.get("name"),
        description: row.get("description"),
        source_uri: row.get("source_uri"),
        checksum: row.get("checksum"),
        required_sensitivity_max: row.get("required_sensitivity_max"),
        config_template: row.get("config_template"),
        status: row.get("status"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

fn row_to_contract(row: PgRow) -> MissionContract {
    MissionContract {
        id: row.get("id"),
        mission_id: row.get("mission_id"),
        actor_id: row.get("actor_id"),
        competency_id: row.get("competency_id"),
        title: row.get("title"),
        sensitivity_level: row.get("sensitivity_level"),
        execution_namespace: row.get("execution_namespace"),
        injected_skills: row.get("injected_skills"),
        allowed_mcps: row.get("allowed_mcps"),
        applied_rule_ids: row.get("applied_rule_ids"),
        budget_usd: row.get("budget_usd"),
        status: row.get("status"),
        evaluation_score: row.get("evaluation_score"),
        created_by: row.get("created_by"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
        completed_at: row.get("completed_at"),
    }
}

pub fn talent_routes() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/talent/competencies",
            get(list_competencies).post(upsert_competency),
        )
        .route(
            "/api/v1/talent/competencies/{slug}/match",
            get(match_actors_for_competency),
        )
        .route(
            "/api/v1/talent/actors/{actor_id}/competencies/{competency_id}/evaluate",
            post(evaluate_actor_competency),
        )
        .route("/api/v1/talent/skills", get(list_skills).post(upsert_skill))
        .route(
            "/api/v1/talent/contracts",
            get(list_contracts).post(create_contract),
        )
        .route(
            "/api/v1/talent/contracts/{mission_id}",
            get(get_contract).patch(update_contract),
        )
        .layer(middleware::from_fn(amaraki_auth_middleware))
}

async fn list_competencies(State(state): State<AppState>) -> impl IntoResponse {
    match sqlx::query(
        "SELECT id, slug, name, domain, description, default_sensitivity_level, created_at, updated_at
         FROM competencies ORDER BY domain, slug",
    )
    .fetch_all(&state.db_pool)
    .await
    {
        Ok(rows) => {
            let items: Vec<Competency> = rows.into_iter().map(row_to_competency).collect();
            Json(serde_json::json!({ "competencies": items, "count": items.len() })).into_response()
        }
        Err(e) => {
            error!("Failed to list competencies: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn upsert_competency(
    State(state): State<AppState>,
    Json(req): Json<UpsertCompetencyRequest>,
) -> impl IntoResponse {
    if let Err(e) = req.validate() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        )
            .into_response();
    }

    let domain = req.domain.as_deref().unwrap_or("general");
    let sensitivity = req.default_sensitivity_level.as_deref().unwrap_or("medium");

    match sqlx::query(
        r#"
        INSERT INTO competencies (slug, name, domain, description, default_sensitivity_level)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (slug) DO UPDATE SET
            name = EXCLUDED.name,
            domain = EXCLUDED.domain,
            description = COALESCE(EXCLUDED.description, competencies.description),
            default_sensitivity_level = EXCLUDED.default_sensitivity_level,
            updated_at = now()
        RETURNING id, slug, name, domain, description, default_sensitivity_level, created_at, updated_at
        "#,
    )
    .bind(req.slug.trim())
    .bind(req.name.trim())
    .bind(domain)
    .bind(&req.description)
    .bind(sensitivity)
    .fetch_one(&state.db_pool)
    .await
    {
        Ok(row) => (StatusCode::CREATED, Json(row_to_competency(row))).into_response(),
        Err(e) => {
            error!("Failed to upsert competency: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn match_actors_for_competency(
    State(state): State<AppState>,
    Path(slug): Path<String>,
) -> impl IntoResponse {
    match sqlx::query(
        r#"
        SELECT
            a.id AS actor_id,
            a.name AS actor_name,
            a.status AS actor_status,
            a.sensitivity_level,
            c.slug AS competency_slug,
            ac.proficiency_score,
            ac.missions_count,
            ac.success_count,
            ac.last_evaluated_at
        FROM actor_competencies ac
        JOIN operational_actors a ON a.id = ac.actor_id
        JOIN competencies c ON c.id = ac.competency_id
        WHERE c.slug = $1 AND a.status = 'active'
        ORDER BY ac.proficiency_score DESC, ac.missions_count DESC
        "#,
    )
    .bind(slug.trim())
    .fetch_all(&state.db_pool)
    .await
    {
        Ok(rows) => {
            let matches: Vec<RankedActorMatch> = rows
                .into_iter()
                .map(|r| RankedActorMatch {
                    actor_id: r.get("actor_id"),
                    actor_name: r.get("actor_name"),
                    actor_status: r.get("actor_status"),
                    sensitivity_level: r.get("sensitivity_level"),
                    competency_slug: r.get("competency_slug"),
                    proficiency_score: r.get("proficiency_score"),
                    missions_count: r.get("missions_count"),
                    success_count: r.get("success_count"),
                    last_evaluated_at: r.get("last_evaluated_at"),
                })
                .collect();
            Json(serde_json::json!({
                "competency": slug,
                "matches": matches,
                "count": matches.len()
            }))
            .into_response()
        }
        Err(e) => {
            error!("Failed to match actors for competency {}: {}", slug, e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn evaluate_actor_competency(
    State(state): State<AppState>,
    Path((actor_id, competency_id)): Path<(i64, i64)>,
    Json(req): Json<EvaluateCompetencyRequest>,
) -> impl IntoResponse {
    if let Err(e) = req.validate() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        )
            .into_response();
    }

    let existing = sqlx::query(
        "SELECT proficiency_score, missions_count, success_count
         FROM actor_competencies WHERE actor_id = $1 AND competency_id = $2",
    )
    .bind(actor_id)
    .bind(competency_id)
    .fetch_optional(&state.db_pool)
    .await;

    let (prev_score, prev_missions, prev_success) = match existing {
        Ok(Some(row)) => (
            row.get::<f64, _>("proficiency_score"),
            row.get::<i64, _>("missions_count"),
            row.get::<i64, _>("success_count"),
        ),
        Ok(None) => (50.0, 0, 0),
        Err(e) => {
            error!("Failed to load actor_competencies: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };

    let new_score = compute_updated_proficiency_score(prev_score, prev_missions, req.score);
    let new_missions = prev_missions + 1;
    let new_success = prev_success + i64::from(req.succeeded);

    match sqlx::query(
        r#"
        INSERT INTO actor_competencies (actor_id, competency_id, proficiency_score, missions_count, success_count, last_evaluated_at)
        VALUES ($1, $2, $3, $4, $5, now())
        ON CONFLICT (actor_id, competency_id) DO UPDATE SET
            proficiency_score = EXCLUDED.proficiency_score,
            missions_count = EXCLUDED.missions_count,
            success_count = EXCLUDED.success_count,
            last_evaluated_at = now(),
            updated_at = now()
        RETURNING id, actor_id, competency_id, proficiency_score, missions_count, success_count, last_evaluated_at
        "#,
    )
    .bind(actor_id)
    .bind(competency_id)
    .bind(new_score)
    .bind(new_missions)
    .bind(new_success)
    .fetch_one(&state.db_pool)
    .await
    {
        Ok(row) => Json(serde_json::json!({
            "actor_id": row.get::<i64, _>("actor_id"),
            "competency_id": row.get::<i64, _>("competency_id"),
            "proficiency_score": row.get::<f64, _>("proficiency_score"),
            "missions_count": row.get::<i64, _>("missions_count"),
            "success_count": row.get::<i64, _>("success_count"),
        }))
        .into_response(),
        Err(e) => {
            error!("Failed to evaluate actor competency: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn list_skills(
    State(state): State<AppState>,
    Query(filter): Query<SkillFilterQuery>,
) -> impl IntoResponse {
    let status_filter = filter.status.as_deref().unwrap_or("active");
    let rows_res = if let Some(ref kind) = filter.kind {
        sqlx::query(
            "SELECT id, slug, version, kind, name, description, source_uri, checksum,
                    required_sensitivity_max, config_template, status, created_at, updated_at
             FROM skills WHERE status = $1 AND kind = $2 ORDER BY slug, version DESC",
        )
        .bind(status_filter)
        .bind(kind)
        .fetch_all(&state.db_pool)
        .await
    } else {
        sqlx::query(
            "SELECT id, slug, version, kind, name, description, source_uri, checksum,
                    required_sensitivity_max, config_template, status, created_at, updated_at
             FROM skills WHERE status = $1 ORDER BY slug, version DESC",
        )
        .bind(status_filter)
        .fetch_all(&state.db_pool)
        .await
    };

    match rows_res {
        Ok(rows) => {
            let skills: Vec<VersionedSkill> = rows.into_iter().map(row_to_skill).collect();
            Json(serde_json::json!({ "skills": skills, "count": skills.len() })).into_response()
        }
        Err(e) => {
            error!("Failed to list skills: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn upsert_skill(
    State(state): State<AppState>,
    Json(req): Json<UpsertSkillRequest>,
) -> impl IntoResponse {
    if let Err(e) = req.validate() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        )
            .into_response();
    }

    let sensitivity_max = req
        .required_sensitivity_max
        .as_deref()
        .unwrap_or("critical");
    let status = req.status.as_deref().unwrap_or("active");
    let template = req
        .config_template
        .clone()
        .unwrap_or_else(|| serde_json::json!({}));

    match sqlx::query(
        r#"
        INSERT INTO skills (slug, version, kind, name, description, source_uri, checksum, required_sensitivity_max, config_template, status)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        ON CONFLICT (slug, version) DO UPDATE SET
            kind = EXCLUDED.kind,
            name = EXCLUDED.name,
            description = COALESCE(EXCLUDED.description, skills.description),
            source_uri = COALESCE(EXCLUDED.source_uri, skills.source_uri),
            checksum = COALESCE(EXCLUDED.checksum, skills.checksum),
            required_sensitivity_max = EXCLUDED.required_sensitivity_max,
            config_template = EXCLUDED.config_template,
            status = EXCLUDED.status,
            updated_at = now()
        RETURNING id, slug, version, kind, name, description, source_uri, checksum,
                  required_sensitivity_max, config_template, status, created_at, updated_at
        "#,
    )
    .bind(req.slug.trim())
    .bind(req.version.trim())
    .bind(req.kind.trim())
    .bind(req.name.trim())
    .bind(&req.description)
    .bind(&req.source_uri)
    .bind(&req.checksum)
    .bind(sensitivity_max)
    .bind(template)
    .bind(status)
    .fetch_one(&state.db_pool)
    .await
    {
        Ok(row) => (StatusCode::CREATED, Json(row_to_skill(row))).into_response(),
        Err(e) => {
            error!("Failed to upsert skill: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn list_contracts(
    State(state): State<AppState>,
    Query(filter): Query<ContractFilterQuery>,
) -> impl IntoResponse {
    let rows_res = sqlx::query(
        r#"
        SELECT id, mission_id, actor_id, competency_id, title, sensitivity_level,
               execution_namespace, injected_skills, allowed_mcps, applied_rule_ids,
               budget_usd, status, evaluation_score, created_by, created_at, updated_at, completed_at
        FROM mission_contracts
        WHERE ($1::text IS NULL OR status = $1)
          AND ($2::text IS NULL OR sensitivity_level = $2)
        ORDER BY created_at DESC
        LIMIT 100
        "#,
    )
    .bind(filter.status.as_deref())
    .bind(filter.sensitivity_level.as_deref())
    .fetch_all(&state.db_pool)
    .await;

    match rows_res {
        Ok(rows) => {
            let contracts: Vec<MissionContract> = rows.into_iter().map(row_to_contract).collect();
            Json(serde_json::json!({ "contracts": contracts, "count": contracts.len() }))
                .into_response()
        }
        Err(e) => {
            error!("Failed to list mission contracts: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn create_contract(
    State(state): State<AppState>,
    Json(req): Json<CreateMissionContractRequest>,
) -> impl IntoResponse {
    if let Err(e) = req.validate() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        )
            .into_response();
    }

    let sensitivity = req.resolved_sensitivity();
    let execution_namespace = resolve_execution_namespace(sensitivity);
    let injected_skills = req
        .injected_skills
        .clone()
        .unwrap_or_else(|| serde_json::json!([]));
    let allowed_mcps = req
        .allowed_mcps
        .clone()
        .unwrap_or_else(|| serde_json::json!([]));
    let applied_rule_ids = req
        .applied_rule_ids
        .clone()
        .unwrap_or_else(|| serde_json::json!([]));

    match sqlx::query(
        r#"
        INSERT INTO mission_contracts (
            mission_id, actor_id, competency_id, title, sensitivity_level,
            execution_namespace, injected_skills, allowed_mcps, applied_rule_ids,
            budget_usd, status, created_by
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'active', $11)
        RETURNING id, mission_id, actor_id, competency_id, title, sensitivity_level,
                  execution_namespace, injected_skills, allowed_mcps, applied_rule_ids,
                  budget_usd, status, evaluation_score, created_by, created_at, updated_at, completed_at
        "#,
    )
    .bind(req.mission_id.trim())
    .bind(req.actor_id)
    .bind(req.competency_id)
    .bind(req.title.trim())
    .bind(sensitivity)
    .bind(execution_namespace)
    .bind(injected_skills)
    .bind(allowed_mcps)
    .bind(applied_rule_ids)
    .bind(req.budget_usd)
    .bind(&req.created_by)
    .fetch_one(&state.db_pool)
    .await
    {
        Ok(row) => (StatusCode::CREATED, Json(row_to_contract(row))).into_response(),
        Err(e) => {
            error!("Failed to create mission contract: {}", e);
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn get_contract(
    State(state): State<AppState>,
    Path(mission_id): Path<String>,
) -> impl IntoResponse {
    match sqlx::query(
        r#"
        SELECT id, mission_id, actor_id, competency_id, title, sensitivity_level,
               execution_namespace, injected_skills, allowed_mcps, applied_rule_ids,
               budget_usd, status, evaluation_score, created_by, created_at, updated_at, completed_at
        FROM mission_contracts WHERE mission_id = $1
        "#,
    )
    .bind(mission_id.trim())
    .fetch_optional(&state.db_pool)
    .await
    {
        Ok(Some(row)) => Json(row_to_contract(row)).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("Contract '{}' not found", mission_id) })),
        )
            .into_response(),
        Err(e) => {
            error!("Failed to fetch contract {}: {}", mission_id, e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn update_contract(
    State(state): State<AppState>,
    Path(mission_id): Path<String>,
    Json(req): Json<UpdateMissionContractRequest>,
) -> impl IntoResponse {
    if let Err(e) = req.validate() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        )
            .into_response();
    }

    let is_terminal = matches!(
        req.status.as_deref(),
        Some("completed") | Some("failed") | Some("cancelled")
    );

    match sqlx::query(
        r#"
        UPDATE mission_contracts
        SET
            status = COALESCE($2, status),
            evaluation_score = COALESCE($3, evaluation_score),
            completed_at = CASE WHEN $4 THEN COALESCE(completed_at, now()) ELSE completed_at END,
            updated_at = now()
        WHERE mission_id = $1
        RETURNING id, mission_id, actor_id, competency_id, title, sensitivity_level,
                  execution_namespace, injected_skills, allowed_mcps, applied_rule_ids,
                  budget_usd, status, evaluation_score, created_by, created_at, updated_at, completed_at
        "#,
    )
    .bind(mission_id.trim())
    .bind(req.status.as_deref())
    .bind(req.evaluation_score)
    .bind(is_terminal)
    .fetch_optional(&state.db_pool)
    .await
    {
        Ok(Some(row)) => Json(row_to_contract(row)).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("Contract '{}' not found", mission_id) })),
        )
            .into_response(),
        Err(e) => {
            error!("Failed to update contract {}: {}", mission_id, e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}
