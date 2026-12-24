use crate::domain::acl::AclContext;
use crate::domain::ports::GraphRepository;
use anyhow::Result;
use async_trait::async_trait;
use serde_json::{json, Value};
use std::time::Duration;
use tracing::warn;

/// Builds an ACL-enforced Memgraph Cypher query so filtering happens inside the graph engine
/// (zero post-hoc filtering of unauthorized nodes).
pub fn build_acl_cypher_query(service_names: &[String], acl: &AclContext) -> Value {
    let allowed_levels: Vec<String> = acl
        .allowed_role_levels()
        .into_iter()
        .map(|s| s.to_string())
        .collect();
    json!({
        "cypher": "MATCH (s:Service)-[r*1..2]-(n) \
                   WHERE s.name IN $services \
                   AND coalesce(s.tenant_id, $tenant_id) = $tenant_id \
                   AND coalesce(n.tenant_id, $tenant_id) = $tenant_id \
                   AND coalesce(s.sensitivity_level, 'standard') IN $allowed_levels \
                   AND coalesce(n.sensitivity_level, 'standard') IN $allowed_levels \
                   AND (size(coalesce(n.acl_roles, [])) = 0 OR any(role IN n.acl_roles WHERE role IN $acl_roles)) \
                   RETURN s.name AS service, labels(n) AS labels, n.name AS related, \
                          coalesce(n.sensitivity_level, 'standard') AS sensitivity_level \
                   LIMIT 25",
        "params": {
            "services": service_names,
            "tenant_id": acl.tenant_id,
            "allowed_levels": allowed_levels,
            "acl_roles": acl.acl_roles,
        }
    })
}

/// Builds an idempotent `MERGE` Cypher statement for `POST /api/graph/sync` scoped to `acl`.
pub fn build_graph_sync_cypher(
    node_name: &str,
    sensitivity_level: &str,
    acl: &AclContext,
) -> Value {
    json!({
        "cypher": "MERGE (s:Service {name: $name, tenant_id: $tenant_id}) \
                   SET s.sensitivity_level = $sensitivity_level, \
                       s.acl_roles = $acl_roles, \
                       s.mission_id = $mission_id \
                   RETURN s.name AS name",
        "params": {
            "name": node_name,
            "tenant_id": acl.tenant_id,
            "sensitivity_level": sensitivity_level,
            "acl_roles": acl.acl_roles,
            "mission_id": acl.mission_id,
        }
    })
}

pub struct MemgraphRepository {
    base_url: Option<String>,
    client: reqwest::Client,
}

impl MemgraphRepository {
    pub fn from_env() -> Self {
        let base_url = std::env::var("MEMGRAPH_HTTP_URL")
            .ok()
            .filter(|s| !s.trim().is_empty());
        Self::new(base_url)
    }

    pub fn new(base_url: Option<String>) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self { base_url, client }
    }
}

#[async_trait]
impl GraphRepository for MemgraphRepository {
    async fn query_context(
        &self,
        service_names: &[String],
        acl: &AclContext,
    ) -> Result<Vec<Value>> {
        let Some(ref memgraph_url) = self.base_url else {
            return Ok(Vec::new());
        };
        if service_names.is_empty() {
            return Ok(Vec::new());
        }

        let payload = build_acl_cypher_query(service_names, acl);
        match self
            .client
            .post(format!("{}/query", memgraph_url.trim_end_matches('/')))
            .json(&payload)
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                let body = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
                Ok(body
                    .get("results")
                    .and_then(|r| r.as_array())
                    .cloned()
                    .unwrap_or_default())
            }
            Ok(resp) => {
                warn!("Memgraph HTTP query returned {}", resp.status());
                Ok(Vec::new())
            }
            Err(e) => {
                warn!("Memgraph unreachable (graceful fallback): {}", e);
                Ok(Vec::new())
            }
        }
    }

    async fn sync_nodes(&self, nodes: Vec<Value>, acl: &AclContext) -> Result<usize> {
        let mut synced = 0usize;
        for node in nodes {
            let Some(name) = node.get("name").and_then(|v| v.as_str()).map(str::trim) else {
                continue;
            };
            if name.is_empty() {
                continue;
            }
            let sensitivity = node
                .get("sensitivity_level")
                .and_then(|v| v.as_str())
                .unwrap_or("standard");
            if !acl.permits_sensitivity(sensitivity) {
                continue;
            }

            if let Some(ref memgraph_url) = self.base_url {
                let payload = build_graph_sync_cypher(name, sensitivity, acl);
                match self
                    .client
                    .post(format!("{}/query", memgraph_url.trim_end_matches('/')))
                    .json(&payload)
                    .send()
                    .await
                {
                    Ok(resp) if resp.status().is_success() => synced += 1,
                    Ok(resp) => warn!("Memgraph sync returned {} for '{}'", resp.status(), name),
                    Err(e) => warn!("Memgraph sync error for '{}': {}", name, e),
                }
            } else {
                synced += 1;
            }
        }
        Ok(synced)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_t_p3_01_memgraph_cypher_pushes_acl_filters() {
        let acl = AclContext::from_raw_headers(
            Some("section9"),
            Some("m-1"),
            Some("standard,public"),
            Some("agent-std"),
            None,
            None,
        )
        .unwrap();
        let q = build_acl_cypher_query(&["pylos".into()], &acl);
        let cypher = q["cypher"].as_str().unwrap();
        assert!(cypher.contains("tenant_id"));
        assert!(cypher.contains("sensitivity_level"));
        assert!(cypher.contains("acl_roles"));
        let levels = q["params"]["allowed_levels"].as_array().unwrap();
        assert!(!levels.iter().any(|v| v == "confidential"));
    }

    #[tokio::test]
    async fn test_t_p3_04_graph_sync_skips_unauthorized_nodes() {
        let acl = AclContext::from_raw_headers(
            Some("section9"),
            Some("m-2"),
            Some("standard,public"),
            Some("agent-std"),
            None,
            None,
        )
        .unwrap();
        let repo = MemgraphRepository::new(None);
        let synced = repo
            .sync_nodes(
                vec![
                    json!({"name": "svc-public", "sensitivity_level": "public"}),
                    json!({"name": "svc-standard", "sensitivity_level": "standard"}),
                    json!({"name": "svc-secret", "sensitivity_level": "confidential"}),
                ],
                &acl,
            )
            .await
            .unwrap();
        assert_eq!(synced, 2);

        let cypher = build_graph_sync_cypher("svc-standard", "standard", &acl);
        assert!(cypher["cypher"].as_str().unwrap().contains("MERGE"));
        assert_eq!(cypher["params"]["tenant_id"], "section9");
    }
}
