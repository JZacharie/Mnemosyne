use crate::domain::acl::MissionAclContext;
use crate::domain::governance::{validate_in, VALID_SENSITIVITY_LEVELS};
use crate::interfaces::http::governance_handlers::amaraki_auth_middleware;
use crate::AppState;
use axum::{
    extract::{Query, State},
    http::StatusCode,
    middleware,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::Row;
use std::time::Duration;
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
    pub acl: MissionAclContext,
    #[serde(default)]
    pub include_graph: bool,
    #[serde(default)]
    pub service_names: Vec<String>,
}

pub fn memory_routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/rag/hybrid", post(hybrid_rag_query))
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
        .layer(middleware::from_fn(amaraki_auth_middleware))
}

async fn query_memgraph_context(service_names: &[String]) -> Vec<Value> {
    let Some(memgraph_url) = std::env::var("MEMGRAPH_HTTP_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
    else {
        return Vec::new();
    };
    if service_names.is_empty() {
        return Vec::new();
    }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

    match client
        .post(format!("{}/query", memgraph_url.trim_end_matches('/')))
        .json(&json!({
            "cypher": "MATCH (s:Service)-[r*1..2]-(n) WHERE s.name IN $services RETURN s.name AS service, labels(n) AS labels, n.name AS related LIMIT 25",
            "params": { "services": service_names }
        }))
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => resp
            .json::<Value>()
            .await
            .ok()
            .and_then(|v| v.get("results").and_then(|r| r.as_array()).cloned())
            .unwrap_or_default(),
        Ok(resp) => {
            warn!("Memgraph HTTP query returned {}", resp.status());
            Vec::new()
        }
        Err(e) => {
            warn!("Memgraph unreachable (graceful fallback): {}", e);
            Vec::new()
        }
    }
}

async fn hybrid_rag_query(
    State(state): State<AppState>,
    Json(req): Json<HybridRagRequest>,
) -> impl IntoResponse {
    let limit = req.limit.unwrap_or(5).clamp(1, 50);
    let allowed_levels = req.acl.max_rank().allowed_sql_levels();
    let acl_scope = req.acl.cache_scope_hash();

    // 1. Vector search (Qdrant) with mandatory upstream ACL/RBAC filtering before reranking
    let vector_results = match state
        .retrieval_use_case
        .execute_with_acl(&req.query, &state.collection_name, limit, &req.acl)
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

    // 2. Structured SQL Enterprise Memories (ACL-filtered by sensitivity_level)
    let like_pat = format!("%{}%", req.query.trim());
    let episodic = sqlx::query(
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
    .fetch_all(&state.db_pool)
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

    let decisions = sqlx::query(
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
    .fetch_all(&state.db_pool)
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

    // 3. Knowledge Graph expansion (Memgraph, 1-2 hops)
    let graph_context = if req.include_graph {
        query_memgraph_context(&req.service_names).await
    } else {
        Vec::new()
    };

    Json(json!({
        "mission_id": req.acl.mission_id,
        "acl_scope": acl_scope,
        "max_sensitivity": req.acl.max_sensitivity,
        "vector_results": vector_results,
        "episodic_memories": episodic,
        "architectural_decisions": decisions,
        "graph_context": graph_context,
    }))
    .into_response()
}

async fn list_episodic_memories(
    State(state): State<AppState>,
    Query(q): Query<MemoryFilterQuery>,
) -> impl IntoResponse {
    let max_sens = q.max_sensitivity.as_deref().unwrap_or("medium");
    let allowed = crate::domain::acl::SensitivityRank::parse(max_sens)
        .unwrap_or(crate::domain::acl::SensitivityRank::Low)
        .allowed_sql_levels();
    let lim = q.limit.unwrap_or(50).clamp(1, 200);

    match sqlx::query(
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
    .fetch_all(&state.db_pool)
    .await
    {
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

    let domain = req.domain.as_deref().unwrap_or("general");
    let tags = req.tags.unwrap_or_else(|| json!([]));

    match sqlx::query(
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
    .bind(&req.mission_id)
    .bind(&req.actor_name)
    .bind(category)
    .bind(sensitivity)
    .bind(domain)
    .bind(req.title.trim())
    .bind(req.summary.trim())
    .bind(&req.root_cause)
    .bind(&req.lessons_learned)
    .bind(tags)
    .fetch_one(&state.db_pool)
    .await
    {
        Ok(r) => (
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
            .into_response(),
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
    Query(q): Query<MemoryFilterQuery>,
) -> impl IntoResponse {
    let max_sens = q.max_sensitivity.as_deref().unwrap_or("medium");
    let allowed = crate::domain::acl::SensitivityRank::parse(max_sens)
        .unwrap_or(crate::domain::acl::SensitivityRank::Low)
        .allowed_sql_levels();
    let lim = q.limit.unwrap_or(50).clamp(1, 200);

    match sqlx::query(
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
    .fetch_all(&state.db_pool)
    .await
    {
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

    let domain = req.domain.as_deref().unwrap_or("architecture");
    let services = req.affected_services.unwrap_or_else(|| json!([]));

    match sqlx::query(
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
    .bind(&req.decided_by)
    .fetch_one(&state.db_pool)
    .await
    {
        Ok(r) => (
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
            .into_response(),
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
    Query(q): Query<MemoryFilterQuery>,
) -> impl IntoResponse {
    let max_sens = q.max_sensitivity.as_deref().unwrap_or("medium");
    let allowed = crate::domain::acl::SensitivityRank::parse(max_sens)
        .unwrap_or(crate::domain::acl::SensitivityRank::Low)
        .allowed_sql_levels();
    let lim = q.limit.unwrap_or(50).clamp(1, 200);

    match sqlx::query(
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
    .fetch_all(&state.db_pool)
    .await
    {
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

    let domain = req.domain.as_deref().unwrap_or("organization");
    let metadata = req.metadata.unwrap_or_else(|| json!({}));

    match sqlx::query(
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
    .bind(&req.updated_by)
    .fetch_one(&state.db_pool)
    .await
    {
        Ok(r) => (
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
            .into_response(),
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
