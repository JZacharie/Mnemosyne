//! CoALA 4-Tier Agent Memory Engine (JZacharie/Mnemosyne#94):
//! - Tier 1: Working Memory (Redis keyspace + ACL-hash partitioned cache)
//! - Tier 2: Episodic Memory (missions, traces, post-mortems)
//! - Tier 3: Semantic & Decisional Memory (Mem0-style atomic facts < 300 tokens + ADRs)
//! - Tier 4: Procedural Memory (strictly isolated in GitOps Skills Factory)

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

pub const MAX_ATOMIC_FACTS_TOKEN_BUDGET: usize = 300;
pub const WORKING_MEMORY_DEFAULT_TTL_SECS: u64 = 1800;
pub const MISSION_LOCK_TTL_SECS: u64 = 300;
pub const RAG_CACHE_TTL_SECS: u64 = 180;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryTier {
    Working,
    Episodic,
    Semantic,
    Decisional,
    Procedural,
}

impl MemoryTier {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Working => "working",
            Self::Episodic => "episodic",
            Self::Semantic => "semantic",
            Self::Decisional => "decisional",
            Self::Procedural => "procedural",
        }
    }

    /// Procedural memory (Skills Factory) is versioned in GitOps and must never be written
    /// through the runtime episodic/semantic API (T-MEM-01).
    pub fn allows_runtime_write(&self) -> bool {
        !matches!(self, Self::Procedural)
    }
}

/// Redis keyspace builder guaranteeing strict tenant + ACL partitioning (T-MEM-03).
pub struct WorkingMemoryKeyspace;

impl WorkingMemoryKeyspace {
    pub fn scratchpad_key(mission_id: &str) -> String {
        format!("s9:wm:{}:scratchpad", mission_id.trim())
    }

    pub fn mission_lock_key(repo: &str, resource: &str) -> String {
        format!("s9:lock:mission:{}:{}", repo.trim(), resource.trim())
    }

    /// Computes a deterministic SHA-256 prefix over sorted ACL roles so two contracts with
    /// different permissions can never collide in the Redis RAG cache.
    pub fn acl_hash(acl_roles: &[String]) -> String {
        let mut sorted: Vec<String> = acl_roles
            .iter()
            .map(|r| r.trim().to_ascii_lowercase())
            .filter(|r| !r.is_empty())
            .collect();
        sorted.sort();
        sorted.dedup();
        let digest = Sha256::digest(sorted.join(",").as_bytes());
        hex::encode(&digest[..8])
    }

    pub fn rag_cache_key(tenant_id: &str, acl_roles: &[String], query_hash: &str) -> String {
        format!(
            "s9:rag:cache:{}:{}:{}",
            tenant_id.trim(),
            Self::acl_hash(acl_roles),
            query_hash.trim()
        )
    }
}

/// Atomic fact extracted post-mission (Mem0 EAV pattern).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AtomicFact {
    pub subject: String,
    pub predicate: String,
    pub object: String,
    pub confidence: f32,
}

impl AtomicFact {
    pub fn render_line(&self) -> String {
        format!(
            "- {} {} {}",
            self.subject.trim(),
            self.predicate.trim(),
            self.object.trim()
        )
    }

    fn dedup_key(&self) -> (String, String, String) {
        (
            self.subject.trim().to_ascii_lowercase(),
            self.predicate.trim().to_ascii_lowercase(),
            self.object.trim().to_ascii_lowercase(),
        )
    }
}

/// Estimates token footprint conservatively (~4 chars/token).
pub fn estimate_tokens(text: &str) -> usize {
    text.len().div_ceil(4)
}

/// Deduplicates and packs atomic facts strictly within `max_tokens` (default 300 tokens)
/// to eliminate context stuffing (T-MEM-02).
pub fn pack_atomic_facts(facts: &[AtomicFact], max_tokens: usize) -> (Vec<AtomicFact>, String) {
    let budget = if max_tokens == 0 {
        MAX_ATOMIC_FACTS_TOKEN_BUDGET
    } else {
        max_tokens
    };

    let mut ranked: Vec<&AtomicFact> = facts.iter().collect();
    ranked.sort_by(|a, b| b.confidence.total_cmp(&a.confidence));

    let mut seen: HashSet<(String, String, String)> = HashSet::new();
    let mut kept: Vec<AtomicFact> = Vec::new();
    let mut lines: Vec<String> = Vec::new();
    let mut used_tokens = 0usize;

    for fact in ranked {
        if fact.subject.trim().is_empty()
            || fact.predicate.trim().is_empty()
            || fact.object.trim().is_empty()
        {
            continue;
        }
        if !seen.insert(fact.dedup_key()) {
            continue;
        }
        let line = fact.render_line();
        let line_tokens = estimate_tokens(&line) + 1;
        if used_tokens + line_tokens > budget {
            break;
        }
        used_tokens += line_tokens;
        lines.push(line);
        kept.push(fact.clone());
    }

    (kept, lines.join("\n"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryAuditAction {
    Read,
    Write,
    Invalidate,
    AclDenied,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryAuditEntry {
    pub tenant_id: String,
    pub mission_id: String,
    pub agent_id: String,
    pub action: MemoryAuditAction,
    pub memory_tier: MemoryTier,
    pub acl_scope: String,
    pub hits_returned: u32,
    pub latency_ms: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_coala_tier_isolation_blocks_procedural_runtime_writes() {
        assert!(MemoryTier::Working.allows_runtime_write());
        assert!(MemoryTier::Episodic.allows_runtime_write());
        assert!(MemoryTier::Semantic.allows_runtime_write());
        assert!(MemoryTier::Decisional.allows_runtime_write());
        assert!(!MemoryTier::Procedural.allows_runtime_write());
    }

    #[test]
    fn test_mem0_atomic_fact_packing_deduplicates_and_stays_under_300_tokens() {
        let mut raw = Vec::new();
        for i in 0..40 {
            raw.push(AtomicFact {
                subject: format!("svc:service-{}", i),
                predicate: "depends_on".into(),
                object: format!("db:postgres-cluster-jo3-shard-{}", i),
                confidence: 0.95 - (i as f32 * 0.01),
            });
        }
        // Duplicate of highest-confidence fact
        raw.push(raw[0].clone());

        let (kept, rendered) = pack_atomic_facts(&raw, MAX_ATOMIC_FACTS_TOKEN_BUDGET);
        assert!(!kept.is_empty());
        assert!(kept.len() < 40);
        assert!(estimate_tokens(&rendered) <= MAX_ATOMIC_FACTS_TOKEN_BUDGET);
        // Ensure no duplicate of svc:service-0
        assert_eq!(
            kept.iter().filter(|f| f.subject == "svc:service-0").count(),
            1
        );
    }

    #[test]
    fn test_redis_acl_cache_key_prevents_cross_scope_leaks() {
        let k_conf = WorkingMemoryKeyspace::rag_cache_key(
            "section9",
            &["confidential".into(), "standard".into()],
            "q-hash-99",
        );
        let k_std = WorkingMemoryKeyspace::rag_cache_key(
            "section9",
            &["standard".into(), "public".into()],
            "q-hash-99",
        );
        assert_ne!(k_conf, k_std);
        assert_eq!(
            WorkingMemoryKeyspace::scratchpad_key("m-42"),
            "s9:wm:m-42:scratchpad"
        );
        assert_eq!(
            WorkingMemoryKeyspace::mission_lock_key("Mnemosyne", "schema"),
            "s9:lock:mission:Mnemosyne:schema"
        );
    }
}
