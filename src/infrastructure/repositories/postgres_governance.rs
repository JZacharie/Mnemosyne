use crate::domain::governance::{
    extract_capability_specs, BusinessRule, CreateDecisionRequest, CreateRuleRequest,
    EvolutionDecision, FunctionalCapability, OperationalActor, UpsertActorRequest,
};
use crate::domain::ports::GovernanceRepository;
use anyhow::Result;
use async_trait::async_trait;
use sqlx::{postgres::PgRow, PgPool, Row};

pub struct PostgresGovernanceRepository {
    pool: PgPool,
}

impl PostgresGovernanceRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    fn row_to_actor(row: PgRow) -> OperationalActor {
        OperationalActor {
            id: row.get("id"),
            name: row.get("name"),
            actor_type: row.get("actor_type"),
            url: row.get("url"),
            status: row.get("status"),
            version: row.get("version"),
            sensitivity_level: row.get("sensitivity_level"),
            capabilities: row.get("capabilities"),
            registered_at: row.get("registered_at"),
            updated_at: row.get("updated_at"),
        }
    }

    fn row_to_rule(row: PgRow) -> BusinessRule {
        BusinessRule {
            id: row.get("id"),
            name: row.get("name"),
            description: row.get("description"),
            rule_type: row.get("rule_type"),
            conditions: row.get("conditions"),
            status: row.get("status"),
            issued_by: row.get("issued_by"),
            issued_at: row.get("issued_at"),
            expires_at: row.get("expires_at"),
        }
    }

    fn row_to_capability(row: PgRow) -> FunctionalCapability {
        FunctionalCapability {
            id: row.get("id"),
            actor_id: row.get("actor_id"),
            capability_name: row.get("capability_name"),
            description: row.get("description"),
            parameters: row.get("parameters"),
            created_at: row.get("created_at"),
        }
    }

    fn row_to_decision(row: PgRow) -> EvolutionDecision {
        EvolutionDecision {
            id: row.get("id"),
            decision_type: row.get("decision_type"),
            actor_id: row.get("actor_id"),
            description: row.get("description"),
            rationale: row.get("rationale"),
            wave: row.get("wave"),
            status: row.get("status"),
            decided_at: row.get("decided_at"),
            decided_by: row.get("decided_by"),
        }
    }
}

#[async_trait]
impl GovernanceRepository for PostgresGovernanceRepository {
    async fn upsert_actor(&self, req: UpsertActorRequest) -> Result<OperationalActor> {
        req.validate()?;
        let status = req.resolved_status().to_string();
        let sensitivity = req.resolved_sensitivity().to_string();
        let capabilities = req.resolved_capabilities();
        let specs = extract_capability_specs(&capabilities);

        let mut tx = self.pool.begin().await?;

        let row = sqlx::query(
            r#"
            INSERT INTO operational_actors (
                name, actor_type, url, status, version, sensitivity_level, capabilities
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (name) DO UPDATE SET
                actor_type = EXCLUDED.actor_type,
                url = COALESCE(EXCLUDED.url, operational_actors.url),
                status = EXCLUDED.status,
                version = COALESCE(EXCLUDED.version, operational_actors.version),
                sensitivity_level = EXCLUDED.sensitivity_level,
                capabilities = EXCLUDED.capabilities,
                updated_at = now()
            RETURNING id, name, actor_type, url, status, version, sensitivity_level, capabilities, registered_at, updated_at
            "#,
        )
        .bind(&req.name)
        .bind(&req.actor_type)
        .bind(&req.url)
        .bind(&status)
        .bind(&req.version)
        .bind(&sensitivity)
        .bind(&capabilities)
        .fetch_one(&mut *tx)
        .await?;

        let actor = Self::row_to_actor(row);

        for spec in specs {
            sqlx::query(
                r#"
                INSERT INTO functional_capabilities (actor_id, capability_name, description, parameters)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (actor_id, capability_name) DO UPDATE SET
                    description = COALESCE(EXCLUDED.description, functional_capabilities.description),
                    parameters = EXCLUDED.parameters
                "#,
            )
            .bind(actor.id)
            .bind(&spec.capability_name)
            .bind(&spec.description)
            .bind(&spec.parameters)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(actor)
    }

    async fn list_actors(
        &self,
        status: Option<String>,
        actor_type: Option<String>,
    ) -> Result<Vec<OperationalActor>> {
        let rows = sqlx::query(
            r#"
            SELECT id, name, actor_type, url, status, version, sensitivity_level, capabilities, registered_at, updated_at
            FROM operational_actors
            WHERE ($1::text IS NULL OR status = $1)
              AND ($2::text IS NULL OR actor_type = $2)
            ORDER BY id ASC
            "#,
        )
        .bind(status)
        .bind(actor_type)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(Self::row_to_actor).collect())
    }

    async fn get_actor(&self, id: i64) -> Result<Option<OperationalActor>> {
        let row = sqlx::query(
            r#"
            SELECT id, name, actor_type, url, status, version, sensitivity_level, capabilities, registered_at, updated_at
            FROM operational_actors
            WHERE id = $1
            "#,
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(Self::row_to_actor))
    }

    async fn create_rule(&self, req: CreateRuleRequest) -> Result<BusinessRule> {
        req.validate()?;
        let status = req.resolved_status().to_string();
        let conditions = req.resolved_conditions();

        let row = sqlx::query(
            r#"
            INSERT INTO business_rules (name, description, rule_type, conditions, status, issued_by, expires_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            RETURNING id, name, description, rule_type, conditions, status, issued_by, issued_at, expires_at
            "#,
        )
        .bind(&req.name)
        .bind(&req.description)
        .bind(&req.rule_type)
        .bind(&conditions)
        .bind(&status)
        .bind(&req.issued_by)
        .bind(req.expires_at)
        .fetch_one(&self.pool)
        .await?;

        Ok(Self::row_to_rule(row))
    }

    async fn list_capabilities(&self, actor_id: Option<i64>) -> Result<Vec<FunctionalCapability>> {
        let rows = sqlx::query(
            r#"
            SELECT id, actor_id, capability_name, description, parameters, created_at
            FROM functional_capabilities
            WHERE ($1::bigint IS NULL OR actor_id = $1)
            ORDER BY id ASC
            "#,
        )
        .bind(actor_id)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(Self::row_to_capability).collect())
    }

    async fn create_decision(&self, req: CreateDecisionRequest) -> Result<EvolutionDecision> {
        req.validate()?;
        let status = req.resolved_status().to_string();

        let row = sqlx::query(
            r#"
            INSERT INTO evolution_decisions (decision_type, actor_id, description, rationale, wave, status, decided_by)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            RETURNING id, decision_type, actor_id, description, rationale, wave, status, decided_at, decided_by
            "#,
        )
        .bind(&req.decision_type)
        .bind(req.actor_id)
        .bind(&req.description)
        .bind(&req.rationale)
        .bind(&req.wave)
        .bind(&status)
        .bind(&req.decided_by)
        .fetch_one(&self.pool)
        .await?;

        Ok(Self::row_to_decision(row))
    }

    async fn list_decisions(
        &self,
        actor_id: Option<i64>,
        wave: Option<String>,
    ) -> Result<Vec<EvolutionDecision>> {
        let rows = sqlx::query(
            r#"
            SELECT id, decision_type, actor_id, description, rationale, wave, status, decided_at, decided_by
            FROM evolution_decisions
            WHERE ($1::bigint IS NULL OR actor_id = $1)
              AND ($2::text IS NULL OR wave = $2)
            ORDER BY decided_at DESC, id DESC
            "#,
        )
        .bind(actor_id)
        .bind(wave)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(Self::row_to_decision).collect())
    }
}
