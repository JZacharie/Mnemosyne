use crate::domain::acl::{AclContext, MemoryTier, MissionAclContext, SensitivityRank};
use crate::domain::governance::{validate_in, VALID_SENSITIVITY_LEVELS};
use crate::infrastructure::repositories::postgres_memory_audit::apply_rls_session;
use crate::interfaces::http::acl_middleware::require_acl_middleware;
use crate::interfaces::http::governance_handlers::amaraki_auth_middleware;
use crate::AppState;
use axum::{
    extract::{Query, State},
    http::StatusCode,
    middleware,
    response::IntoResponse,
    routing::{get, post},
    Extension, Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::Row;
use tracing::{error, warn};

const VALID_EPISODIC_CATEGORIES: &[&str] = &["mission", "incident", "postmortem", "remediation"];
const VALID_ADR_STATUSES: &[&str] = &["proposed", "accepted", "deprecated", "superseded"];
const VALID_ORG_CATEGORIES: &[&str] = &["standard", "convention", "sla", "policy", "team"];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpisodicMemory {
    pub id: i64,
    pub mission_id: Option<String>,
    pub actor_name: Option<String>,
    pub category: String,
    pub sensitivity_level: String,
    pub domain: String,
    pub title: String,
    pub summary: String,
    pub root_cause: Option<String>,
    pub lessons_learned: Option<String>,
    pub tags: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct CreateEpisodicMemoryRequest {
    pub mission_id: Option<String>,
    pub actor_name: Option<String>,
    pub category: Option<String>,
    pub sensitivity_level: Option<String>,
    pub domain: Option<String>,
    pub title: String,
    pub summary: String,
    pub root_cause: Option<String>,
    pub lessons_learned: Option<String>,
    pub tags: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchitecturalDecision {
    pub id: i64,
    pub adr_code: String,
    pub title: String,
    pub status: String,
    pub sensitivity_level: String,
    pub domain: String,
    pub context: String,
    pub decision: String,
    pub consequences: Option<String>,
    pub affected_services: Value,
    pub decided_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct UpsertAdrRequest {
    pub adr_code: String,
    pub title: String,
    pub status: Option<String>,
    pub sensitivity_level: Option<String>,
    pub domain: Option<String>,
    pub context: String,
    pub decision: String,
    pub consequences: Option<String>,
    pub affected_services: Option<Value>,
    pub decided_by: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrgContextEntry {
    pub id: i64,
    pub key: String,
    pub category: String,
    pub sensitivity_level: String,
    pub domain: String,
    pub title: String,
    pub content: String,
    pub metadata: Value,
    pub updated_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct UpsertOrgContextRequest {
    pub key: String,
    pub category: Option<String>,
    pub sensitivity_level: Option<String>,
    pub domain: Option<String>,
    pub title: String,
    pub content: String,
    pub metadata: Option<Value>,
    pub updated_by: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct MemoryFilterQuery {
    pub max_sensitivity: Option<String>,
    pub domain: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct HybridRagRequest {
    pub query: String,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub acl: Option<MissionAclContext>,
    #[serde(default)]
    pub include_graph: bool,
    #[serde(default)]
    pub service_names: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct GraphSyncRequest {
    pub nodes: Vec<Value>,
}

fn query_cache_hash(query: &str, limit: usize, include_graph: bool, services: &[String]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(query.trim().to_ascii_lowercase().as_bytes());
    hasher.update(b"|");
    hasher.update(limit.to_string().as_bytes());
    hasher.update(b"|");
    hasher.update(if include_graph { b"1" } else { b"0" });
    hasher.update(b"|");
    let mut sorted = services.to_vec();
    sorted.sort();
    hasher.update(sorted.join(",").as_bytes());
    hex::encode(hasher.finalize())[..16].to_string()
}

pub fn memory_routes(state: AppState) -> Router<AppState> {
    Router::new()
        .route("/api/v1/rag/hybrid", post(hybrid_rag_query))
        .route("/api/graph/sync", post(sync_graph_handler))
        .route(
            "/api/v1/memories/episodic",
            get(list_episodic_memories).post(create_episodic_memory),
        )
        .route(
            "/api/v1/memories/decisions",
            get(list_adrs).post(upsert_adr),
        )
        .route(
            "/api/v1/memories/org-context",
            get(list_org_context).post(upsert_org_context),
        )
        .layer(middleware::from_fn_with_state(
            state,
            require_acl_middleware,
        ))
        .layer(middleware::from_fn(amaraki_auth_middleware))
}

async fn sync_graph_handler(
    State(state): State<AppState>,
    Extension(acl): Extension<AclContext>,
    Json(req): Json<GraphSyncRequest>,
) -> impl IntoResponse {
    let start = std::time::Instant::now();
    match state.graph_repo.sync_nodes(req.nodes, &acl).await {
        Ok(synced) => {
            let latency_ms = start.elapsed().as_millis() as i32;
            if let Err(err) = state
                .memory_audit_repo
                .log_memory_event(
                    &acl,
                    "write",
                    MemoryTier::Semantic,
                    synced as i32,
                    Some(latency_ms),
                )
                .await
            {
                warn!("Failed to audit graph sync: {}", err);
            }
            Json(json!({
                "status": "ok",
                "tenant_id": acl.tenant_id,
                "acl_scope": acl.acl_hash(),
                "synced_nodes": synced,
            }))
            .into_response()
        }
        Err(e) => {
            error!("Graph sync failed: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn hybrid_rag_query(
    State(state): State<AppState>,
    Extension(header_acl): Extension<AclContext>,
    Json(req): Json<HybridRagRequest>,
) -> impl IntoResponse {
    let start = std::time::Instant::now();
    let effective_acl = match req.acl {
        Some(ref mission_acl) => match header_acl.narrow_with_mission(mission_acl) {
            Ok(narrowed) => narrowed,
            Err(err) => {
                let reason = err.to_string();
                let _ = state
                    .memory_audit_repo
                    .log_acl_denied(
                        &header_acl.tenant_id,
                        &header_acl.mission_id,
                        &header_acl.actor_id,
                        MemoryTier::Semantic,
                        &reason,
                    )
                    .await;
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({ "error": reason, "action": "acl_denied" })),
                )
                    .into_response();
            }
        },
        None => header_acl.clone(),
    };

    let limit = req.limit.unwrap_or(5).clamp(1, 50);
    let allowed_levels = effective_acl.allowed_sql_levels();
    let acl_scope = effective_acl.acl_hash();
    let qhash = query_cache_hash(&req.query, limit, req.include_graph, &req.service_names);

    if let Ok(Some(cached)) = state.cache_repo.get_cached(&qhash, &effective_acl).await {
        let latency_ms = start.elapsed().as_millis() as i32;
        let _ = state
            .memory_audit_repo
            .log_memory_event(
                &effective_acl,
                "read",
                MemoryTier::Semantic,
                0,
                Some(latency_ms),
            )
            .await;
        return Json(cached).into_response();
    }

    // 1. Vector search (Qdrant) with mandatory upstream engine-level ACL Filter::must
    let vector_results = match state
        .retrieval_use_case
        .execute_with_acl(&req.query, &state.collection_name, limit, &effective_acl)
        .await
    {
        Ok(chunks) => chunks
            .into_iter()
            .map(|c| {
                json!({
                    "content": c.content,
                    "source": c.metadata.file_name,
                    "source_path": c.metadata.source_path,
                    "score": c.score.unwrap_or(0.0),
                })
            })
            .collect::<Vec<_>>(),
        Err(e) => {
            warn!("Hybrid RAG vector retrieval error: {}", e);
            Vec::new()
        }
    };

    // 2. Structured SQL Enterprise Memories inside PostgreSQL RLS transaction
    let like_pat = format!("%{}%", req.query.trim());
    let mut episodic = Vec::new();
    let mut decisions = Vec::new();

    if let Ok(mut tx) = state.db_pool.begin().await {
        if let Err(e) = apply_rls_session(&mut tx, &effective_acl).await {
            warn!("Failed to apply PostgreSQL RLS session: {}", e);
        } else {
            episodic = sqlx::query(
                r#"
                SELECT id, mission_id, actor_name, category, sensitivity_level, domain, title, summary,
                       root_cause, lessons_learned, tags, created_at
                FROM episodic_memories
                WHERE sensitivity_level = ANY($1)
                  AND (title ILIKE $2 OR summary ILIKE $2)
                ORDER BY created_at DESC LIMIT 5
                "#,
            )
            .bind(&allowed_levels)
            .bind(&like_pat)
            .fetch_all(&mut *tx)
            .await
            .map(|rows| {
                rows.into_iter()
                    .map(|r| EpisodicMemory {
                        id: r.get("id"),
                        mission_id: r.get("mission_id"),
                        actor_name: r.get("actor_name"),
                        category: r.get("category"),
                        sensitivity_level: r.get("sensitivity_level"),
                        domain: r.get("domain"),
                        title: r.get("title"),
                        summary: r.get("summary"),
                        root_cause: r.get("root_cause"),
                        lessons_learned: r.get("lessons_learned"),
                        tags: r.get("tags"),
                        created_at: r.get("created_at"),
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

            decisions = sqlx::query(
                r#"
                SELECT id, adr_code, title, status, sensitivity_level, domain, context, decision,
                       consequences, affected_services, decided_by, created_at, updated_at
                FROM architectural_decisions
                WHERE sensitivity_level = ANY($1)
                  AND (title ILIKE $2 OR decision ILIKE $2 OR context ILIKE $2)
                ORDER BY updated_at DESC LIMIT 5
                "#,
            )
            .bind(&allowed_levels)
            .bind(&like_pat)
            .fetch_all(&mut *tx)
            .await
            .map(|rows| {
                rows.into_iter()
                    .map(|r| ArchitecturalDecision {
                        id: r.get("id"),
                        adr_code: r.get("adr_code"),
                        title: r.get("title"),
                        status: r.get("status"),
                        sensitivity_level: r.get("sensitivity_level"),
                        domain: r.get("domain"),
                        context: r.get("context"),
                        decision: r.get("decision"),
                        consequences: r.get("consequences"),
                        affected_services: r.get("affected_services"),
                        decided_by: r.get("decided_by"),
                        created_at: r.get("created_at"),
                        updated_at: r.get("updated_at"),
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        }
        let _ = tx.commit().await;
    }

    // 3. Knowledge Graph expansion (Memgraph, 1-2 hops, ACL-filtered in Cypher WHERE)
    let graph_context = if req.include_graph {
        state
            .graph_repo
            .query_context(&req.service_names, &effective_acl)
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };

    let response_body = json!({
        "tenant_id": effective_acl.tenant_id,
        "mission_id": effective_acl.mission_id,
        "acl_scope": acl_scope,
        "max_sensitivity": effective_acl.max_sensitivity.as_sql_str(),
        "vector_results": vector_results,
        "episodic_memories": episodic,
        "architectural_decisions": decisions,
        "graph_context": graph_context,
    });

    let total_hits =
        (vector_results.len() + episodic.len() + decisions.len() + graph_context.len()) as i32;
    let latency_ms = start.elapsed().as_millis() as i32;
    let _ = state
        .cache_repo
        .set_cached(&qhash, &response_body, 60, &effective_acl)
        .await;
    if let Err(err) = state
        .memory_audit_repo
        .log_memory_event(
            &effective_acl,
            "read",
            MemoryTier::Semantic,
            total_hits,
            Some(latency_ms),
        )
        .await
    {
        warn!("Failed to audit hybrid RAG query: {}", err);
    }

    Json(response_body).into_response()
}

async fn list_episodic_memories(
    State(state): State<AppState>,
    Extension(acl): Extension<AclContext>,
    Query(q): Query<MemoryFilterQuery>,
) -> impl IntoResponse {
    let requested_rank = q
        .max_sensitivity
        .as_deref()
        .and_then(SensitivityRank::parse)
        .unwrap_or(acl.max_sensitivity);
    let effective_rank = requested_rank.min(acl.max_sensitivity);
    let allowed = effective_rank.allowed_sql_levels();
    let lim = q.limit.unwrap_or(50).clamp(1, 200);

    let mut tx = match state.db_pool.begin().await {
        Ok(tx) => tx,
        Err(e) => {
            error!("Failed to begin transaction: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };
    if let Err(e) = apply_rls_session(&mut tx, &acl).await {
        error!("Failed to apply RLS session: {}", e);
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }

    let result = sqlx::query(
        r#"
        SELECT id, mission_id, actor_name, category, sensitivity_level, domain, title, summary,
               root_cause, lessons_learned, tags, created_at
        FROM episodic_memories
        WHERE sensitivity_level = ANY($1)
          AND ($2::text IS NULL OR domain = $2)
        ORDER BY created_at DESC LIMIT $3
        "#,
    )
    .bind(&allowed)
    .bind(q.domain.as_deref())
    .bind(lim)
    .fetch_all(&mut *tx)
    .await;
    let _ = tx.commit().await;

    match result {
        Ok(rows) => {
            let items: Vec<EpisodicMemory> = rows
                .into_iter()
                .map(|r| EpisodicMemory {
                    id: r.get("id"),
                    mission_id: r.get("mission_id"),
                    actor_name: r.get("actor_name"),
                    category: r.get("category"),
                    sensitivity_level: r.get("sensitivity_level"),
                    domain: r.get("domain"),
                    title: r.get("title"),
                    summary: r.get("summary"),
                    root_cause: r.get("root_cause"),
                    lessons_learned: r.get("lessons_learned"),
                    tags: r.get("tags"),
                    created_at: r.get("created_at"),
                })
                .collect();
            let _ = state
                .memory_audit_repo
                .log_memory_event(&acl, "read", MemoryTier::Episodic, items.len() as i32, None)
                .await;
            Json(json!({ "episodic_memories": items, "count": items.len() })).into_response()
        }
        Err(e) => {
            error!("Failed to list episodic memories: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn create_episodic_memory(
    State(state): State<AppState>,
    Extension(acl): Extension<AclContext>,
    Json(req): Json<CreateEpisodicMemoryRequest>,
) -> impl IntoResponse {
    let category = req.category.as_deref().unwrap_or("mission");
    let sensitivity = req.sensitivity_level.as_deref().unwrap_or("medium");
    if req.title.trim().is_empty()
        || req.summary.trim().is_empty()
        || validate_in(category, VALID_EPISODIC_CATEGORIES, "category").is_err()
        || validate_in(sensitivity, VALID_SENSITIVITY_LEVELS, "sensitivity_level").is_err()
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Invalid episodic memory payload" })),
        )
            .into_response();
    }
    if !acl.permits_sensitivity(sensitivity) {
        let _ = state
            .memory_audit_repo
            .log_acl_denied(
                &acl.tenant_id,
                &acl.mission_id,
                &acl.actor_id,
                MemoryTier::Episodic,
                "write sensitivity exceeds acl",
            )
            .await;
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "Sensitivity exceeds authorized ACL", "action": "acl_denied" })),
        )
            .into_response();
    }

    let domain = req.domain.as_deref().unwrap_or("general");
    let tags = req.tags.unwrap_or_else(|| json!([]));

    let mut tx = match state.db_pool.begin().await {
        Ok(tx) => tx,
        Err(e) => {
            error!("Failed to begin transaction: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };
    if let Err(e) = apply_rls_session(&mut tx, &acl).await {
        error!("Failed to apply RLS session: {}", e);
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }

    let result = sqlx::query(
        r#"
        INSERT INTO episodic_memories (
            mission_id, actor_name, category, sensitivity_level, domain,
            title, summary, root_cause, lessons_learned, tags
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        RETURNING id, mission_id, actor_name, category, sensitivity_level, domain,
                  title, summary, root_cause, lessons_learned, tags, created_at
        "#,
    )
    .bind(req.mission_id.as_deref().unwrap_or(&acl.mission_id))
    .bind(req.actor_name.as_deref().unwrap_or(&acl.actor_id))
    .bind(category)
    .bind(sensitivity)
    .bind(domain)
    .bind(req.title.trim())
    .bind(req.summary.trim())
    .bind(&req.root_cause)
    .bind(&req.lessons_learned)
    .bind(tags)
    .fetch_one(&mut *tx)
    .await;
    let _ = tx.commit().await;

    match result {
        Ok(r) => {
            let _ = state
                .memory_audit_repo
                .log_memory_event(&acl, "write", MemoryTier::Episodic, 1, None)
                .await;
            (
                StatusCode::CREATED,
                Json(EpisodicMemory {
                    id: r.get("id"),
                    mission_id: r.get("mission_id"),
                    actor_name: r.get("actor_name"),
                    category: r.get("category"),
                    sensitivity_level: r.get("sensitivity_level"),
                    domain: r.get("domain"),
                    title: r.get("title"),
                    summary: r.get("summary"),
                    root_cause: r.get("root_cause"),
                    lessons_learned: r.get("lessons_learned"),
                    tags: r.get("tags"),
                    created_at: r.get("created_at"),
                }),
            )
                .into_response()
        }
        Err(e) => {
            error!("Failed to create episodic memory: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn list_adrs(
    State(state): State<AppState>,
    Extension(acl): Extension<AclContext>,
    Query(q): Query<MemoryFilterQuery>,
) -> impl IntoResponse {
    let requested_rank = q
        .max_sensitivity
        .as_deref()
        .and_then(SensitivityRank::parse)
        .unwrap_or(acl.max_sensitivity);
    let effective_rank = requested_rank.min(acl.max_sensitivity);
    let allowed = effective_rank.allowed_sql_levels();
    let lim = q.limit.unwrap_or(50).clamp(1, 200);

    let mut tx = match state.db_pool.begin().await {
        Ok(tx) => tx,
        Err(e) => {
            error!("Failed to begin transaction: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };
    if let Err(e) = apply_rls_session(&mut tx, &acl).await {
        error!("Failed to apply RLS session: {}", e);
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }

    let result = sqlx::query(
        r#"
        SELECT id, adr_code, title, status, sensitivity_level, domain, context, decision,
               consequences, affected_services, decided_by, created_at, updated_at
        FROM architectural_decisions
        WHERE sensitivity_level = ANY($1)
          AND ($2::text IS NULL OR domain = $2)
        ORDER BY updated_at DESC LIMIT $3
        "#,
    )
    .bind(&allowed)
    .bind(q.domain.as_deref())
    .bind(lim)
    .fetch_all(&mut *tx)
    .await;
    let _ = tx.commit().await;

    match result {
        Ok(rows) => {
            let items: Vec<ArchitecturalDecision> = rows
                .into_iter()
                .map(|r| ArchitecturalDecision {
                    id: r.get("id"),
                    adr_code: r.get("adr_code"),
                    title: r.get("title"),
                    status: r.get("status"),
                    sensitivity_level: r.get("sensitivity_level"),
                    domain: r.get("domain"),
                    context: r.get("context"),
                    decision: r.get("decision"),
                    consequences: r.get("consequences"),
                    affected_services: r.get("affected_services"),
                    decided_by: r.get("decided_by"),
                    created_at: r.get("created_at"),
                    updated_at: r.get("updated_at"),
                })
                .collect();
            let _ = state
                .memory_audit_repo
                .log_memory_event(
                    &acl,
                    "read",
                    MemoryTier::Decisional,
                    items.len() as i32,
                    None,
                )
                .await;
            Json(json!({ "decisions": items, "count": items.len() })).into_response()
        }
        Err(e) => {
            error!("Failed to list ADRs: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn upsert_adr(
    State(state): State<AppState>,
    Extension(acl): Extension<AclContext>,
    Json(req): Json<UpsertAdrRequest>,
) -> impl IntoResponse {
    let status = req.status.as_deref().unwrap_or("accepted");
    let sensitivity = req.sensitivity_level.as_deref().unwrap_or("medium");
    if req.adr_code.trim().is_empty()
        || req.title.trim().is_empty()
        || validate_in(status, VALID_ADR_STATUSES, "status").is_err()
        || validate_in(sensitivity, VALID_SENSITIVITY_LEVELS, "sensitivity_level").is_err()
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Invalid ADR payload" })),
        )
            .into_response();
    }
    if !acl.permits_sensitivity(sensitivity) {
        let _ = state
            .memory_audit_repo
            .log_acl_denied(
                &acl.tenant_id,
                &acl.mission_id,
                &acl.actor_id,
                MemoryTier::Decisional,
                "write sensitivity exceeds acl",
            )
            .await;
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "Sensitivity exceeds authorized ACL", "action": "acl_denied" })),
        )
            .into_response();
    }

    let domain = req.domain.as_deref().unwrap_or("architecture");
    let services = req.affected_services.unwrap_or_else(|| json!([]));

    let mut tx = match state.db_pool.begin().await {
        Ok(tx) => tx,
        Err(e) => {
            error!("Failed to begin transaction: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };
    if let Err(e) = apply_rls_session(&mut tx, &acl).await {
        error!("Failed to apply RLS session: {}", e);
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }

    let result = sqlx::query(
        r#"
        INSERT INTO architectural_decisions (
            adr_code, title, status, sensitivity_level, domain,
            context, decision, consequences, affected_services, decided_by
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        ON CONFLICT (adr_code) DO UPDATE SET
            title = EXCLUDED.title,
            status = EXCLUDED.status,
            sensitivity_level = EXCLUDED.sensitivity_level,
            domain = EXCLUDED.domain,
            context = EXCLUDED.context,
            decision = EXCLUDED.decision,
            consequences = COALESCE(EXCLUDED.consequences, architectural_decisions.consequences),
            affected_services = EXCLUDED.affected_services,
            decided_by = COALESCE(EXCLUDED.decided_by, architectural_decisions.decided_by),
            updated_at = now()
        RETURNING id, adr_code, title, status, sensitivity_level, domain, context, decision,
                  consequences, affected_services, decided_by, created_at, updated_at
        "#,
    )
    .bind(req.adr_code.trim())
    .bind(req.title.trim())
    .bind(status)
    .bind(sensitivity)
    .bind(domain)
    .bind(&req.context)
    .bind(&req.decision)
    .bind(&req.consequences)
    .bind(services)
    .bind(req.decided_by.as_deref().unwrap_or(&acl.actor_id))
    .fetch_one(&mut *tx)
    .await;
    let _ = tx.commit().await;

    match result {
        Ok(r) => {
            let _ = state
                .memory_audit_repo
                .log_memory_event(&acl, "write", MemoryTier::Decisional, 1, None)
                .await;
            (
                StatusCode::CREATED,
                Json(ArchitecturalDecision {
                    id: r.get("id"),
                    adr_code: r.get("adr_code"),
                    title: r.get("title"),
                    status: r.get("status"),
                    sensitivity_level: r.get("sensitivity_level"),
                    domain: r.get("domain"),
                    context: r.get("context"),
                    decision: r.get("decision"),
                    consequences: r.get("consequences"),
                    affected_services: r.get("affected_services"),
                    decided_by: r.get("decided_by"),
                    created_at: r.get("created_at"),
                    updated_at: r.get("updated_at"),
                }),
            )
                .into_response()
        }
        Err(e) => {
            error!("Failed to upsert ADR: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn list_org_context(
    State(state): State<AppState>,
    Extension(acl): Extension<AclContext>,
    Query(q): Query<MemoryFilterQuery>,
) -> impl IntoResponse {
    let requested_rank = q
        .max_sensitivity
        .as_deref()
        .and_then(SensitivityRank::parse)
        .unwrap_or(acl.max_sensitivity);
    let effective_rank = requested_rank.min(acl.max_sensitivity);
    let allowed = effective_rank.allowed_sql_levels();
    let lim = q.limit.unwrap_or(50).clamp(1, 200);

    let mut tx = match state.db_pool.begin().await {
        Ok(tx) => tx,
        Err(e) => {
            error!("Failed to begin transaction: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };
    if let Err(e) = apply_rls_session(&mut tx, &acl).await {
        error!("Failed to apply RLS session: {}", e);
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }

    let result = sqlx::query(
        r#"
        SELECT id, key, category, sensitivity_level, domain, title, content,
               metadata, updated_by, created_at, updated_at
        FROM org_context
        WHERE sensitivity_level = ANY($1)
          AND ($2::text IS NULL OR domain = $2)
        ORDER BY category, key LIMIT $3
        "#,
    )
    .bind(&allowed)
    .bind(q.domain.as_deref())
    .bind(lim)
    .fetch_all(&mut *tx)
    .await;
    let _ = tx.commit().await;

    match result {
        Ok(rows) => {
            let items: Vec<OrgContextEntry> = rows
                .into_iter()
                .map(|r| OrgContextEntry {
                    id: r.get("id"),
                    key: r.get("key"),
                    category: r.get("category"),
                    sensitivity_level: r.get("sensitivity_level"),
                    domain: r.get("domain"),
                    title: r.get("title"),
                    content: r.get("content"),
                    metadata: r.get("metadata"),
                    updated_by: r.get("updated_by"),
                    created_at: r.get("created_at"),
                    updated_at: r.get("updated_at"),
                })
                .collect();
            let _ = state
                .memory_audit_repo
                .log_memory_event(&acl, "read", MemoryTier::Semantic, items.len() as i32, None)
                .await;
            Json(json!({ "org_context": items, "count": items.len() })).into_response()
        }
        Err(e) => {
            error!("Failed to list org_context: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}

async fn upsert_org_context(
    State(state): State<AppState>,
    Extension(acl): Extension<AclContext>,
    Json(req): Json<UpsertOrgContextRequest>,
) -> impl IntoResponse {
    let category = req.category.as_deref().unwrap_or("standard");
    let sensitivity = req.sensitivity_level.as_deref().unwrap_or("low");
    if req.key.trim().is_empty()
        || req.title.trim().is_empty()
        || req.content.trim().is_empty()
        || validate_in(category, VALID_ORG_CATEGORIES, "category").is_err()
        || validate_in(sensitivity, VALID_SENSITIVITY_LEVELS, "sensitivity_level").is_err()
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Invalid org_context payload" })),
        )
            .into_response();
    }
    if !acl.permits_sensitivity(sensitivity) {
        let _ = state
            .memory_audit_repo
            .log_acl_denied(
                &acl.tenant_id,
                &acl.mission_id,
                &acl.actor_id,
                MemoryTier::Semantic,
                "write sensitivity exceeds acl",
            )
            .await;
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "Sensitivity exceeds authorized ACL", "action": "acl_denied" })),
        )
            .into_response();
    }

    let domain = req.domain.as_deref().unwrap_or("organization");
    let metadata = req.metadata.unwrap_or_else(|| json!({}));

    let mut tx = match state.db_pool.begin().await {
        Ok(tx) => tx,
        Err(e) => {
            error!("Failed to begin transaction: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };
    if let Err(e) = apply_rls_session(&mut tx, &acl).await {
        error!("Failed to apply RLS session: {}", e);
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }

    let result = sqlx::query(
        r#"
        INSERT INTO org_context (key, category, sensitivity_level, domain, title, content, metadata, updated_by)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (key) DO UPDATE SET
            category = EXCLUDED.category,
            sensitivity_level = EXCLUDED.sensitivity_level,
            domain = EXCLUDED.domain,
            title = EXCLUDED.title,
            content = EXCLUDED.content,
            metadata = EXCLUDED.metadata,
            updated_by = COALESCE(EXCLUDED.updated_by, org_context.updated_by),
            updated_at = now()
        RETURNING id, key, category, sensitivity_level, domain, title, content,
                  metadata, updated_by, created_at, updated_at
        "#,
    )
    .bind(req.key.trim())
    .bind(category)
    .bind(sensitivity)
    .bind(domain)
    .bind(req.title.trim())
    .bind(req.content.trim())
    .bind(metadata)
    .bind(req.updated_by.as_deref().unwrap_or(&acl.actor_id))
    .fetch_one(&mut *tx)
    .await;
    let _ = tx.commit().await;

    match result {
        Ok(r) => {
            let _ = state
                .memory_audit_repo
                .log_memory_event(&acl, "write", MemoryTier::Semantic, 1, None)
                .await;
            (
                StatusCode::CREATED,
                Json(OrgContextEntry {
                    id: r.get("id"),
                    key: r.get("key"),
                    category: r.get("category"),
                    sensitivity_level: r.get("sensitivity_level"),
                    domain: r.get("domain"),
                    title: r.get("title"),
                    content: r.get("content"),
                    metadata: r.get("metadata"),
                    updated_by: r.get("updated_by"),
                    created_at: r.get("created_at"),
                    updated_at: r.get("updated_at"),
                }),
            )
                .into_response()
        }
        Err(e) => {
            error!("Failed to upsert org_context: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    }
}
