use crate::domain::aidlc::{
    AidlcAuditEntry, AidlcUnit, AidlcWorkflow, AuditFilter, CreateAuditEntryRequest,
    CreateUnitRequest, CreateWorkflowRequest, UpdateUnitRequest, UpdateWorkflowRequest,
};
use crate::domain::ports::AidlcRepository;
use anyhow::Result;
use async_trait::async_trait;
use sqlx::{postgres::PgRow, PgPool, QueryBuilder, Row};

pub struct PostgresAidlcRepository {
    pool: PgPool,
}

impl PostgresAidlcRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    fn row_to_workflow(row: PgRow) -> AidlcWorkflow {
        AidlcWorkflow {
            id: row.get("id"),
            name: row.get("name"),
            description: row.get("description"),
            current_phase: row.get("current_phase"),
            status: row.get("status"),
            shared_context: row.get("shared_context"),
            target_repo: row.get("target_repo"),
            created_by: row.get("created_by"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        }
    }

    fn row_to_unit(row: PgRow) -> AidlcUnit {
        AidlcUnit {
            id: row.get("id"),
            workflow_id: row.get("workflow_id"),
            name: row.get("name"),
            description: row.get("description"),
            unit_type: row.get("unit_type"),
            status: row.get("status"),
            acceptance_criteria: row.get("acceptance_criteria"),
            artifacts: row.get("artifacts"),
            assigned_actor: row.get("assigned_actor"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        }
    }

    fn row_to_audit_entry(row: PgRow) -> AidlcAuditEntry {
        AidlcAuditEntry {
            id: row.get("id"),
            workflow_id: row.get("workflow_id"),
            unit_id: row.get("unit_id"),
            actor_name: row.get("actor_name"),
            phase: row.get("phase"),
            event_type: row.get("event_type"),
            prompt_hash: row.get("prompt_hash"),
            decision: row.get("decision"),
            approved_by: row.get("approved_by"),
            trace_id: row.get("trace_id"),
            metadata: row.get("metadata"),
            created_at: row.get("created_at"),
        }
    }
}

#[async_trait]
impl AidlcRepository for PostgresAidlcRepository {
    async fn create_workflow(&self, req: CreateWorkflowRequest) -> Result<AidlcWorkflow> {
        req.validate()?;
        let phase = req.resolved_phase().to_string();
        let status = req.resolved_status().to_string();
        let shared_context = req.resolved_shared_context();

        let row = sqlx::query(
            r#"
            INSERT INTO aidlc_workflows (
                name, description, current_phase, status, shared_context, target_repo, created_by
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            RETURNING id, name, description, current_phase, status, shared_context, target_repo, created_by, created_at, updated_at
            "#,
        )
        .bind(&req.name)
        .bind(&req.description)
        .bind(&phase)
        .bind(&status)
        .bind(&shared_context)
        .bind(&req.target_repo)
        .bind(&req.created_by)
        .fetch_one(&self.pool)
        .await?;

        Ok(Self::row_to_workflow(row))
    }

    async fn list_workflows(
        &self,
        status: Option<String>,
        current_phase: Option<String>,
        target_repo: Option<String>,
    ) -> Result<Vec<AidlcWorkflow>> {
        let mut qb = QueryBuilder::new(
            "SELECT id, name, description, current_phase, status, shared_context, target_repo, created_by, created_at, updated_at FROM aidlc_workflows WHERE 1=1",
        );
        if let Some(ref s) = status {
            qb.push(" AND status = ").push_bind(s);
        }
        if let Some(ref p) = current_phase {
            qb.push(" AND current_phase = ").push_bind(p);
        }
        if let Some(ref r) = target_repo {
            qb.push(" AND target_repo = ").push_bind(r);
        }
        qb.push(" ORDER BY updated_at DESC, id DESC");

        let rows = qb.build().fetch_all(&self.pool).await?;
        Ok(rows.into_iter().map(Self::row_to_workflow).collect())
    }

    async fn get_workflow(&self, id: i64) -> Result<Option<AidlcWorkflow>> {
        let row = sqlx::query(
            r#"
            SELECT id, name, description, current_phase, status, shared_context, target_repo, created_by, created_at, updated_at
            FROM aidlc_workflows
            WHERE id = $1
            "#,
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(Self::row_to_workflow))
    }

    async fn update_workflow(
        &self,
        id: i64,
        req: UpdateWorkflowRequest,
    ) -> Result<Option<AidlcWorkflow>> {
        req.validate()?;
        let row = sqlx::query(
            r#"
            UPDATE aidlc_workflows
            SET name = COALESCE($2, name),
                description = COALESCE($3, description),
                current_phase = COALESCE($4, current_phase),
                status = COALESCE($5, status),
                shared_context = COALESCE($6, shared_context),
                target_repo = COALESCE($7, target_repo),
                updated_at = now()
            WHERE id = $1
            RETURNING id, name, description, current_phase, status, shared_context, target_repo, created_by, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&req.name)
        .bind(&req.description)
        .bind(&req.current_phase)
        .bind(&req.status)
        .bind(&req.shared_context)
        .bind(&req.target_repo)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(Self::row_to_workflow))
    }

    async fn create_unit(
        &self,
        workflow_id: i64,
        req: CreateUnitRequest,
    ) -> Result<Option<AidlcUnit>> {
        req.validate()?;

        let exists: Option<i64> =
            sqlx::query_scalar("SELECT id FROM aidlc_workflows WHERE id = $1")
                .bind(workflow_id)
                .fetch_optional(&self.pool)
                .await?;
        if exists.is_none() {
            return Ok(None);
        }

        let unit_type = req.resolved_unit_type().to_string();
        let status = req.resolved_status().to_string();
        let acceptance_criteria = req.resolved_acceptance_criteria();
        let artifacts = req.resolved_artifacts();

        let row = sqlx::query(
            r#"
            INSERT INTO aidlc_units (
                workflow_id, name, description, unit_type, status, acceptance_criteria, artifacts, assigned_actor
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            RETURNING id, workflow_id, name, description, unit_type, status, acceptance_criteria, artifacts, assigned_actor, created_at, updated_at
            "#,
        )
        .bind(workflow_id)
        .bind(&req.name)
        .bind(&req.description)
        .bind(&unit_type)
        .bind(&status)
        .bind(&acceptance_criteria)
        .bind(&artifacts)
        .bind(&req.assigned_actor)
        .fetch_one(&self.pool)
        .await?;

        Ok(Some(Self::row_to_unit(row)))
    }

    async fn list_units(&self, workflow_id: i64, status: Option<String>) -> Result<Vec<AidlcUnit>> {
        let mut qb = QueryBuilder::new(
            "SELECT id, workflow_id, name, description, unit_type, status, acceptance_criteria, artifacts, assigned_actor, created_at, updated_at FROM aidlc_units WHERE workflow_id = ",
        );
        qb.push_bind(workflow_id);
        if let Some(ref s) = status {
            qb.push(" AND status = ").push_bind(s);
        }
        qb.push(" ORDER BY id ASC");

        let rows = qb.build().fetch_all(&self.pool).await?;
        Ok(rows.into_iter().map(Self::row_to_unit).collect())
    }

    async fn get_unit(&self, workflow_id: i64, unit_id: i64) -> Result<Option<AidlcUnit>> {
        let row = sqlx::query(
            r#"
            SELECT id, workflow_id, name, description, unit_type, status, acceptance_criteria, artifacts, assigned_actor, created_at, updated_at
            FROM aidlc_units
            WHERE workflow_id = $1 AND id = $2
            "#,
        )
        .bind(workflow_id)
        .bind(unit_id)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(Self::row_to_unit))
    }

    async fn update_unit(
        &self,
        workflow_id: i64,
        unit_id: i64,
        req: UpdateUnitRequest,
    ) -> Result<Option<AidlcUnit>> {
        req.validate()?;
        let row = sqlx::query(
            r#"
            UPDATE aidlc_units
            SET name = COALESCE($3, name),
                description = COALESCE($4, description),
                unit_type = COALESCE($5, unit_type),
                status = COALESCE($6, status),
                acceptance_criteria = COALESCE($7, acceptance_criteria),
                artifacts = COALESCE($8, artifacts),
                assigned_actor = COALESCE($9, assigned_actor),
                updated_at = now()
            WHERE workflow_id = $1 AND id = $2
            RETURNING id, workflow_id, name, description, unit_type, status, acceptance_criteria, artifacts, assigned_actor, created_at, updated_at
            "#,
        )
        .bind(workflow_id)
        .bind(unit_id)
        .bind(&req.name)
        .bind(&req.description)
        .bind(&req.unit_type)
        .bind(&req.status)
        .bind(&req.acceptance_criteria)
        .bind(&req.artifacts)
        .bind(&req.assigned_actor)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(Self::row_to_unit))
    }

    async fn append_audit_entry(&self, req: CreateAuditEntryRequest) -> Result<AidlcAuditEntry> {
        req.validate()?;
        let metadata = req.resolved_metadata();

        let row = sqlx::query(
            r#"
            INSERT INTO aidlc_audit_trail (
                workflow_id, unit_id, actor_name, phase, event_type, prompt_hash, decision, approved_by, trace_id, metadata
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            RETURNING id, workflow_id, unit_id, actor_name, phase, event_type, prompt_hash, decision, approved_by, trace_id, metadata, created_at
            "#,
        )
        .bind(req.workflow_id)
        .bind(req.unit_id)
        .bind(&req.actor_name)
        .bind(&req.phase)
        .bind(&req.event_type)
        .bind(&req.prompt_hash)
        .bind(&req.decision)
        .bind(&req.approved_by)
        .bind(&req.trace_id)
        .bind(&metadata)
        .fetch_one(&self.pool)
        .await?;

        Ok(Self::row_to_audit_entry(row))
    }

    async fn list_audit_entries(&self, filter: AuditFilter) -> Result<Vec<AidlcAuditEntry>> {
        let mut qb = QueryBuilder::new(
            "SELECT id, workflow_id, unit_id, actor_name, phase, event_type, prompt_hash, decision, approved_by, trace_id, metadata, created_at FROM aidlc_audit_trail WHERE 1=1",
        );
        if let Some(wf_id) = filter.workflow_id {
            qb.push(" AND workflow_id = ").push_bind(wf_id);
        }
        if let Some(u_id) = filter.unit_id {
            qb.push(" AND unit_id = ").push_bind(u_id);
        }
        if let Some(ref actor) = filter.actor_name {
            qb.push(" AND actor_name = ").push_bind(actor);
        }
        if let Some(ref phase) = filter.phase {
            qb.push(" AND phase = ").push_bind(phase);
        }
        if let Some(ref event_type) = filter.event_type {
            qb.push(" AND event_type = ").push_bind(event_type);
        }
        if let Some(ref trace_id) = filter.trace_id {
            qb.push(" AND trace_id = ").push_bind(trace_id);
        }

        let limit = filter.limit.unwrap_or(1000).clamp(1, 10_000);
        qb.push(" ORDER BY created_at ASC, id ASC LIMIT ")
            .push_bind(limit);

        let rows = qb.build().fetch_all(&self.pool).await?;
        Ok(rows.into_iter().map(Self::row_to_audit_entry).collect())
    }
}
