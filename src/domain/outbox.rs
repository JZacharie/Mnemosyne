//! Transactional Outbox & PostgreSQL RLS Session Context (JZacharie/Mnemosyne#96).
//!
//! Ensures zero split-brain across PostgreSQL (System of Record), Qdrant (Vector+Sparse),
//! Memgraph (Bi-Temporal Knowledge Graph), and Redis (ACL-partitioned cache).

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutboxAggregateType {
    Episode,
    Fact,
    Decision,
    OrgContext,
    Acl,
}

impl OutboxAggregateType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Episode => "episode",
            Self::Fact => "fact",
            Self::Decision => "decision",
            Self::OrgContext => "org_context",
            Self::Acl => "acl",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutboxEventType {
    Upsert,
    Invalidate,
    AclChanged,
}

impl OutboxEventType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Upsert => "upsert",
            Self::Invalidate => "invalidate",
            Self::AclChanged => "acl_changed",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxEvent {
    pub tenant_id: String,
    pub aggregate_type: OutboxAggregateType,
    pub aggregate_id: String,
    pub event_type: OutboxEventType,
    pub idempotency_key: String,
    pub payload: Value,
}

impl OutboxEvent {
    /// Builds a deterministic, collision-free idempotency key for safe Outbox retries & DR replay.
    pub fn new(
        tenant_id: impl Into<String>,
        aggregate_type: OutboxAggregateType,
        aggregate_id: impl Into<String>,
        event_type: OutboxEventType,
        version: u32,
        payload: Value,
    ) -> Self {
        let tenant = tenant_id.into();
        let agg_id = aggregate_id.into();
        let idempotency_key = format!(
            "{}:{}:{}:{}:v{}",
            tenant,
            aggregate_type.as_str(),
            agg_id,
            event_type.as_str(),
            version
        );
        Self {
            tenant_id: tenant,
            aggregate_type,
            aggregate_id: agg_id,
            event_type,
            idempotency_key,
            payload,
        }
    }
}

/// Computes bounded exponential backoff in seconds for Outbox retries (base 2s, cap 300s).
pub fn next_retry_backoff_secs(retry_count: u32) -> u64 {
    let shift = retry_count.min(8);
    (2u64 << shift).min(300)
}

/// Session parameters applied via `SET LOCAL` inside every PostgreSQL RLS transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RlsSessionContext {
    pub tenant_id: String,
    pub acl_roles: Vec<String>,
}

impl RlsSessionContext {
    pub fn new(tenant_id: impl Into<String>, acl_roles: Vec<String>) -> Result<Self, String> {
        let tenant = tenant_id.into().trim().to_string();
        if tenant.is_empty() {
            return Err("tenant_id cannot be empty for RLS context".into());
        }
        let cleaned: Vec<String> = acl_roles
            .into_iter()
            .map(|r| r.trim().to_ascii_lowercase())
            .filter(|r| {
                !r.is_empty()
                    && r.chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
            })
            .collect();
        if cleaned.is_empty() {
            return Err("acl_roles must contain at least one valid role".into());
        }
        Ok(Self {
            tenant_id: tenant,
            acl_roles: cleaned,
        })
    }

    /// Formats the comma-separated role list for `set_config('s9.acl_roles', ..., true)`.
    pub fn acl_roles_csv(&self) -> String {
        self.acl_roles.join(",")
    }

    /// Deterministic Redis cache partition key preventing cross-scope cache leaks.
    pub fn redis_cache_key(&self, query_hash: &str) -> String {
        let mut sorted = self.acl_roles.clone();
        sorted.sort();
        sorted.dedup();
        format!(
            "s9:rag:cache:{}:{}:{}",
            self.tenant_id,
            sorted.join("+"),
            query_hash
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_outbox_idempotency_key_is_deterministic() {
        let e1 = OutboxEvent::new(
            "section9",
            OutboxAggregateType::Fact,
            "fact-42",
            OutboxEventType::Upsert,
            1,
            json!({"subject": "svc:pylos"}),
        );
        let e2 = OutboxEvent::new(
            "section9",
            OutboxAggregateType::Fact,
            "fact-42",
            OutboxEventType::Upsert,
            1,
            json!({"subject": "svc:pylos"}),
        );
        assert_eq!(e1.idempotency_key, "section9:fact:fact-42:upsert:v1");
        assert_eq!(e1.idempotency_key, e2.idempotency_key);
    }

    #[test]
    fn test_exponential_backoff_caps_at_300s() {
        assert_eq!(next_retry_backoff_secs(0), 2);
        assert_eq!(next_retry_backoff_secs(1), 4);
        assert_eq!(next_retry_backoff_secs(4), 32);
        assert_eq!(next_retry_backoff_secs(10), 300);
    }

    #[test]
    fn test_rls_context_validation_and_redis_partitioning() {
        assert!(RlsSessionContext::new("", vec!["standard".into()]).is_err());
        assert!(RlsSessionContext::new("section9", vec![]).is_err());

        let std_ctx =
            RlsSessionContext::new("section9", vec!["Standard".into(), "public".into()]).unwrap();
        let conf_ctx =
            RlsSessionContext::new("section9", vec!["confidential".into(), "standard".into()])
                .unwrap();

        assert_eq!(std_ctx.acl_roles_csv(), "standard,public");
        assert_ne!(
            std_ctx.redis_cache_key("q123"),
            conf_ctx.redis_cache_key("q123")
        );
        assert_eq!(
            std_ctx.redis_cache_key("q123"),
            "s9:rag:cache:section9:public+standard:q123"
        );
    }
}
