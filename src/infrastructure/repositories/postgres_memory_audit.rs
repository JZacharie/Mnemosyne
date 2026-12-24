use crate::domain::acl::{AclContext, MemoryTier};
use crate::domain::ports::MemoryAuditRepository;
use anyhow::Result;
use async_trait::async_trait;
use sqlx::{PgPool, Postgres, Transaction};

/// Applies mandatory PostgreSQL Row-Level Security (RLS) session parameters inside a transaction.
/// Matches policy `s9_facts_acl_isolation` from `migrations/008_transactional_outbox_rls.sql`.
pub async fn apply_rls_session(tx: &mut Transaction<'_, Postgres>, acl: &AclContext) -> Result<()> {
    let rls = acl.to_rls_context().map_err(|e| anyhow::anyhow!(e))?;
    sqlx::query(
        "SELECT set_config('s9.tenant_id', $1, true), set_config('s9.acl_roles', $2, true)",
    )
    .bind(&rls.tenant_id)
    .bind(rls.acl_roles_csv())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub struct PostgresMemoryAuditRepository {
    pool: PgPool,
}

impl PostgresMemoryAuditRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl MemoryAuditRepository for PostgresMemoryAuditRepository {
    async fn log_memory_event(
        &self,
        acl: &AclContext,
        action: &str,
        tier: MemoryTier,
        hits_returned: i32,
        latency_ms: Option<i32>,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO memory_audit_log (
                tenant_id, mission_id, agent_id, action, memory_tier, acl_scope, hits_returned, latency_ms
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            "#,
        )
        .bind(&acl.tenant_id)
        .bind(&acl.mission_id)
        .bind(&acl.actor_id)
        .bind(action)
        .bind(tier.as_str())
        .bind(acl.acl_hash())
        .bind(hits_returned)
        .bind(latency_ms)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn log_acl_denied(
        &self,
        tenant_id: &str,
        mission_id: &str,
        agent_id: &str,
        tier: MemoryTier,
        reason: &str,
    ) -> Result<()> {
        let safe_tenant = if tenant_id.trim().is_empty() {
            "unknown"
        } else {
            tenant_id.trim()
        };
        let safe_mission = if mission_id.trim().is_empty() {
            "missing"
        } else {
            mission_id.trim()
        };
        let safe_agent = if agent_id.trim().is_empty() {
            "anonymous"
        } else {
            agent_id.trim()
        };
        let scope = format!("denied:{}", reason.chars().take(120).collect::<String>());

        sqlx::query(
            r#"
            INSERT INTO memory_audit_log (
                tenant_id, mission_id, agent_id, action, memory_tier, acl_scope, hits_returned, latency_ms
            )
            VALUES ($1, $2, $3, 'acl_denied', $4, $5, 0, NULL)
            "#,
        )
        .bind(safe_tenant)
        .bind(safe_mission)
        .bind(safe_agent)
        .bind(tier.as_str())
        .bind(scope)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}
