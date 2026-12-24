use crate::domain::acl::AclContext;
use crate::domain::ports::CacheRepository;
use anyhow::Result;
use async_trait::async_trait;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

struct CacheEntry {
    value: Value,
    expires_at: Instant,
}

/// ACL-partitioned cache repository keyed strictly by `s9:rag:cache:{tenant}:{acl_hash}:{query_hash}`.
/// Guarantees zero cross-tenant or cross-sensitivity cache hits.
#[derive(Clone, Default)]
pub struct AclPartitionedCache {
    store: Arc<RwLock<HashMap<String, CacheEntry>>>,
}

impl AclPartitionedCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn build_key(query_hash: &str, acl: &AclContext) -> String {
        acl.redis_cache_key(query_hash)
    }
}

#[async_trait]
impl CacheRepository for AclPartitionedCache {
    async fn get_cached(&self, query_hash: &str, acl: &AclContext) -> Result<Option<Value>> {
        let key = Self::build_key(query_hash, acl);
        let guard = self.store.read().await;
        if let Some(entry) = guard.get(&key) {
            if entry.expires_at > Instant::now() {
                return Ok(Some(entry.value.clone()));
            }
        }
        Ok(None)
    }

    async fn set_cached(
        &self,
        query_hash: &str,
        value: &Value,
        ttl_secs: u64,
        acl: &AclContext,
    ) -> Result<()> {
        let key = Self::build_key(query_hash, acl);
        let mut guard = self.store.write().await;
        guard.insert(
            key,
            CacheEntry {
                value: value.clone(),
                expires_at: Instant::now() + Duration::from_secs(ttl_secs.max(1)),
            },
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn test_t_p3_01_redis_cache_acl_isolation() {
        let cache = AclPartitionedCache::new();
        let std_acl = AclContext::from_raw_headers(
            Some("section9"),
            Some("m-1"),
            Some("standard,public"),
            Some("agent-std"),
            None,
            None,
        )
        .unwrap();
        let conf_acl = AclContext::from_raw_headers(
            Some("section9"),
            Some("m-2"),
            Some("confidential,standard,public"),
            Some("agent-conf"),
            None,
            None,
        )
        .unwrap();

        cache
            .set_cached("hash-q1", &json!({"secret": "top-secret"}), 60, &conf_acl)
            .await
            .unwrap();

        assert!(cache
            .get_cached("hash-q1", &std_acl)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            cache.get_cached("hash-q1", &conf_acl).await.unwrap(),
            Some(json!({"secret": "top-secret"}))
        );
    }
}
