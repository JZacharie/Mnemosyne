//! Bi-Temporal Knowledge Graph Engine (JZacharie/Mnemosyne#95):
//! - Zep / Graphiti non-destructive edge invalidation (`valid_from`, `valid_to`, `recorded_at`, `invalidated_at`)
//! - LightRAG dual-level retrieval (`Local` entity 1-2 hops vs `Global` thematic)
//! - Idempotent Kusanagi cluster topology sync + strict ACL filtering + Memgraph Cypher builder

use serde::{Deserialize, Serialize};
use std::collections::{HashSet, VecDeque};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GraphQueryMode {
    Local,
    Global,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphEdgeSnapshot {
    pub src: String,
    pub rel: String,
    pub dst: String,
    pub acl_roles: Vec<String>,
    pub source_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BiTemporalEdge {
    pub tenant_id: String,
    pub source: String,
    pub src: String,
    pub rel: String,
    pub dst: String,
    pub acl_roles: Vec<String>,
    pub source_hash: String,
    pub valid_from: i64,
    pub valid_to: Option<i64>,
    pub recorded_at: i64,
    pub invalidated_at: Option<i64>,
}

impl BiTemporalEdge {
    pub fn is_valid_at(&self, as_of: i64) -> bool {
        self.valid_from <= as_of && self.valid_to.map(|vt| as_of < vt).unwrap_or(true)
    }

    pub fn is_active(&self) -> bool {
        self.valid_to.is_none() && self.invalidated_at.is_none()
    }

    pub fn permits_roles(&self, contract_roles: &[String]) -> bool {
        self.acl_roles
            .iter()
            .any(|r| contract_roles.iter().any(|cr| cr.eq_ignore_ascii_case(r)))
    }
}

#[derive(Debug, Default, Clone)]
pub struct BiTemporalGraphStore {
    edges: Vec<BiTemporalEdge>,
}

impl BiTemporalGraphStore {
    pub fn new() -> Self {
        Self { edges: Vec::new() }
    }

    pub fn all_edges(&self) -> &[BiTemporalEdge] {
        &self.edges
    }

    /// Idempotent topology sync (T-GRF-01 & T-GRF-04):
    /// - Identical active edge (`src`, `rel`, `dst`, `source_hash`) is untouched (0 duplicates).
    /// - Vanished active edges from the same `source` are non-destructively invalidated (`valid_to = observed_at`).
    /// - New or changed edges are inserted with `valid_from = observed_at`.
    pub fn sync_snapshot(
        &mut self,
        tenant_id: &str,
        source: &str,
        observed_at: i64,
        recorded_at: i64,
        incoming: &[GraphEdgeSnapshot],
    ) {
        let incoming_keys: HashSet<(&str, &str, &str, &str)> = incoming
            .iter()
            .map(|e| {
                (
                    e.src.as_str(),
                    e.rel.as_str(),
                    e.dst.as_str(),
                    e.source_hash.as_str(),
                )
            })
            .collect();

        // 1. Non-destructively invalidate vanished active edges for this tenant + source
        for edge in &mut self.edges {
            if edge.tenant_id == tenant_id && edge.source == source && edge.is_active() {
                let key = (
                    edge.src.as_str(),
                    edge.rel.as_str(),
                    edge.dst.as_str(),
                    edge.source_hash.as_str(),
                );
                if !incoming_keys.contains(&key) {
                    edge.valid_to = Some(observed_at);
                    edge.invalidated_at = Some(recorded_at);
                }
            }
        }

        // 2. Insert only new active edges (idempotent on replay)
        for snap in incoming {
            let already_active = self.edges.iter().any(|e| {
                e.tenant_id == tenant_id
                    && e.source == source
                    && e.is_active()
                    && e.src == snap.src
                    && e.rel == snap.rel
                    && e.dst == snap.dst
                    && e.source_hash == snap.source_hash
            });
            if !already_active {
                self.edges.push(BiTemporalEdge {
                    tenant_id: tenant_id.to_string(),
                    source: source.to_string(),
                    src: snap.src.clone(),
                    rel: snap.rel.clone(),
                    dst: snap.dst.clone(),
                    acl_roles: snap.acl_roles.clone(),
                    source_hash: snap.source_hash.clone(),
                    valid_from: observed_at,
                    valid_to: None,
                    recorded_at,
                    invalidated_at: None,
                });
            }
        }
    }

    /// Point-in-time ACL-filtered traversal (T-GRF-02 & T-GRF-03).
    pub fn query_as_of(
        &self,
        tenant_id: &str,
        entity: &str,
        max_hops: usize,
        as_of: i64,
        contract_roles: &[String],
        mode: GraphQueryMode,
    ) -> Vec<BiTemporalEdge> {
        if mode == GraphQueryMode::Global {
            return self
                .edges
                .iter()
                .filter(|e| {
                    e.tenant_id == tenant_id
                        && e.is_valid_at(as_of)
                        && e.permits_roles(contract_roles)
                })
                .cloned()
                .collect();
        }

        let hops = max_hops.clamp(1, 3);
        let mut visited_nodes: HashSet<String> = HashSet::new();
        let mut queue: VecDeque<(String, usize)> = VecDeque::new();
        let mut matched: Vec<BiTemporalEdge> = Vec::new();
        let mut seen_edges: HashSet<(String, String, String, i64)> = HashSet::new();

        visited_nodes.insert(entity.to_string());
        queue.push_back((entity.to_string(), 0));

        while let Some((node, depth)) = queue.pop_front() {
            if depth >= hops {
                continue;
            }
            for e in &self.edges {
                if e.tenant_id != tenant_id
                    || !e.is_valid_at(as_of)
                    || !e.permits_roles(contract_roles)
                {
                    continue;
                }
                let next_node = if e.src == node {
                    Some(e.dst.as_str())
                } else if e.dst == node {
                    Some(e.src.as_str())
                } else {
                    None
                };
                if let Some(neighbor) = next_node {
                    let ekey = (e.src.clone(), e.rel.clone(), e.dst.clone(), e.valid_from);
                    if seen_edges.insert(ekey) {
                        matched.push(e.clone());
                    }
                    if visited_nodes.insert(neighbor.to_string()) {
                        queue.push_back((neighbor.to_string(), depth + 1));
                    }
                }
            }
        }
        matched
    }
}

/// Returns the parameterized Memgraph Cypher query enforcing bi-temporal `as_of` and ACL filtering.
pub fn memgraph_point_in_time_cypher() -> &'static str {
    "MATCH (a {tenant_id: $tenant_id, id: $entity})-[r*1..2]-(b {tenant_id: $tenant_id}) \
     WHERE all(e IN r WHERE e.valid_from <= $as_of \
       AND (e.valid_to IS NULL OR e.valid_to > $as_of) \
       AND any(role IN e.acl_roles WHERE role IN $contract_roles)) \
     RETURN a, r, b"
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snap(src: &str, rel: &str, dst: &str, roles: &[&str], hash: &str) -> GraphEdgeSnapshot {
        GraphEdgeSnapshot {
            src: src.into(),
            rel: rel.into(),
            dst: dst.into(),
            acl_roles: roles.iter().map(|s| (*s).to_string()).collect(),
            source_hash: hash.into(),
        }
    }

    #[test]
    fn test_non_destructive_invalidation_and_point_in_time_query() {
        let mut g = BiTemporalGraphStore::new();
        let std_roles = vec!["standard".to_string()];

        // T1=100: SvcA -> SvcB
        g.sync_snapshot(
            "section9",
            "kusanagi",
            100,
            100,
            &[snap("svc:a", "DEPENDS_ON", "svc:b", &["standard"], "h1")],
        );
        // Replay same snapshot 3x (T-GRF-04 idempotence)
        for t in [110, 120, 130] {
            g.sync_snapshot(
                "section9",
                "kusanagi",
                t,
                t,
                &[snap("svc:a", "DEPENDS_ON", "svc:b", &["standard"], "h1")],
            );
        }
        assert_eq!(g.all_edges().len(), 1);
        assert_eq!(g.all_edges()[0].valid_from, 100);

        // T2=200: SvcA -> SvcC (SvcB edge must be invalidated, NOT deleted — T-GRF-01)
        g.sync_snapshot(
            "section9",
            "kusanagi",
            200,
            200,
            &[snap("svc:a", "DEPENDS_ON", "svc:c", &["standard"], "h2")],
        );
        assert_eq!(g.all_edges().len(), 2);

        // Point-in-time T1=150 returns SvcB; T2=250 returns SvcC (T-GRF-02)
        let at_150 = g.query_as_of(
            "section9",
            "svc:a",
            1,
            150,
            &std_roles,
            GraphQueryMode::Local,
        );
        assert_eq!(at_150.len(), 1);
        assert_eq!(at_150[0].dst, "svc:b");

        let at_250 = g.query_as_of(
            "section9",
            "svc:a",
            1,
            250,
            &std_roles,
            GraphQueryMode::Local,
        );
        assert_eq!(at_250.len(), 1);
        assert_eq!(at_250[0].dst, "svc:c");
    }

    #[test]
    fn test_graph_acl_filtering_blocks_confidential_2hop_edges() {
        let mut g = BiTemporalGraphStore::new();
        g.sync_snapshot(
            "section9",
            "kusanagi",
            100,
            100,
            &[
                snap("svc:a", "DEPENDS_ON", "svc:b", &["standard"], "h1"),
                snap(
                    "svc:b",
                    "GOVERNED_BY",
                    "rule:secret",
                    &["confidential"],
                    "h2",
                ),
            ],
        );

        let std_hits = g.query_as_of(
            "section9",
            "svc:a",
            2,
            150,
            &["standard".into()],
            GraphQueryMode::Local,
        );
        assert_eq!(std_hits.len(), 1);
        assert_eq!(std_hits[0].dst, "svc:b");

        let conf_hits = g.query_as_of(
            "section9",
            "svc:a",
            2,
            150,
            &["standard".into(), "confidential".into()],
            GraphQueryMode::Local,
        );
        assert_eq!(conf_hits.len(), 2);
        assert!(memgraph_point_in_time_cypher().contains("e.valid_from <= $as_of"));
    }
}
