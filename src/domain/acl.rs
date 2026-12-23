use crate::domain::entities::DocumentChunk;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Ordered sensitivity rank (`Low < Medium < High < Critical`) for strict ACL enforcement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum SensitivityRank {
    Low = 0,
    Medium = 1,
    High = 2,
    Critical = 3,
}

impl SensitivityRank {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "low" | "public" => Some(Self::Low),
            "medium" | "internal" | "standard" => Some(Self::Medium),
            "high" | "sensitive" | "confidential" => Some(Self::High),
            "critical" | "secret" | "restricted" => Some(Self::Critical),
            _ => None,
        }
    }

    pub fn allowed_sql_levels(self) -> Vec<&'static str> {
        match self {
            Self::Low => vec!["low"],
            Self::Medium => vec!["low", "medium"],
            Self::High => vec!["low", "medium", "high"],
            Self::Critical => vec!["low", "medium", "high", "critical"],
        }
    }
}

/// ACL/RBAC context derived from a MissionContract and enforced before RAG reranking.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MissionAclContext {
    pub mission_id: String,
    pub actor_name: String,
    #[serde(default = "default_low_sensitivity")]
    pub max_sensitivity: String,
    #[serde(default)]
    pub allowed_domains: Vec<String>,
    #[serde(default)]
    pub allowed_scopes: Vec<String>,
}

fn default_low_sensitivity() -> String {
    "low".to_string()
}

impl MissionAclContext {
    pub fn max_rank(&self) -> SensitivityRank {
        // Fail-closed: unknown sensitivity defaults to Low (most restrictive)
        SensitivityRank::parse(&self.max_sensitivity).unwrap_or(SensitivityRank::Low)
    }

    /// Returns whether a SQL/graph item at `level` is permitted by this mission contract.
    pub fn permits_level(&self, level: &str) -> bool {
        let item_rank = SensitivityRank::parse(level).unwrap_or(SensitivityRank::Critical);
        item_rank <= self.max_rank()
    }

    /// Returns whether a vector `DocumentChunk` is permitted by this mission contract.
    pub fn permits_chunk(&self, chunk: &DocumentChunk) -> bool {
        let chunk_rank = infer_chunk_sensitivity(chunk);
        if chunk_rank > self.max_rank() {
            return false;
        }

        if !self.allowed_domains.is_empty() {
            let chunk_tags = collect_chunk_tags_lower(chunk);
            let domain_ok = self.allowed_domains.iter().any(|d| {
                let dl = d.trim().to_ascii_lowercase();
                chunk_tags
                    .iter()
                    .any(|t| t == &dl || t == &format!("domain:{}", dl))
                    || chunk
                        .metadata
                        .source_path
                        .to_ascii_lowercase()
                        .contains(&dl)
            });
            if !domain_ok {
                return false;
            }
        }

        if !self.allowed_scopes.is_empty() {
            let path_lower = chunk.metadata.source_path.to_ascii_lowercase();
            let pvc_lower = chunk.metadata.pvc_name.to_ascii_lowercase();
            let scope_ok = self.allowed_scopes.iter().any(|s| {
                let sl = s.trim().to_ascii_lowercase();
                path_lower.contains(&sl) || pvc_lower == sl
            });
            if !scope_ok {
                return false;
            }
        }

        true
    }

    /// Deterministic hash of the ACL boundary used to namespace Dragonfly RAG cache keys.
    pub fn cache_scope_hash(&self) -> String {
        let mut domains = self.allowed_domains.clone();
        domains.sort();
        let mut scopes = self.allowed_scopes.clone();
        scopes.sort();

        let mut hasher = Sha256::new();
        hasher.update(format!("{:?}", self.max_rank()).as_bytes());
        hasher.update(b"|");
        hasher.update(domains.join(",").as_bytes());
        hasher.update(b"|");
        hasher.update(scopes.join(",").as_bytes());
        hex::encode(hasher.finalize())[..16].to_string()
    }
}

fn collect_chunk_tags_lower(chunk: &DocumentChunk) -> Vec<String> {
    let mut tags: Vec<String> = chunk
        .metadata
        .folder_tags
        .iter()
        .map(|t| t.trim().to_ascii_lowercase())
        .collect();
    if let Some(ref inferred) = chunk.metadata.inferred_tags {
        tags.extend(inferred.iter().map(|t| t.trim().to_ascii_lowercase()));
    }
    tags
}

/// Infers sensitivity rank from chunk metadata tags/path (defaults to Medium when untagged).
pub fn infer_chunk_sensitivity(chunk: &DocumentChunk) -> SensitivityRank {
    let mut highest: Option<SensitivityRank> = None;
    for tag in collect_chunk_tags_lower(chunk) {
        let candidate = tag
            .strip_prefix("sensitivity:")
            .or_else(|| tag.strip_prefix("level:"))
            .unwrap_or(&tag);
        if let Some(rank) = SensitivityRank::parse(candidate) {
            highest = Some(highest.map_or(rank, |prev| prev.max(rank)));
        }
    }

    let path_lower = chunk.metadata.source_path.to_ascii_lowercase();
    if path_lower.contains("/critical/") || path_lower.contains("/secrets/") {
        highest = Some(SensitivityRank::Critical);
    } else if path_lower.contains("/confidential/") || path_lower.contains("/sensitive/") {
        highest = Some(highest.map_or(SensitivityRank::High, |p| p.max(SensitivityRank::High)));
    }

    highest.unwrap_or(SensitivityRank::Medium)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::entities::DocumentMetadata;

    fn sample_chunk(path: &str, tags: &[&str]) -> DocumentChunk {
        DocumentChunk {
            content: "sample".to_string(),
            metadata: DocumentMetadata {
                source_path: path.to_string(),
                file_name: "doc.md".to_string(),
                pvc_name: "docs".to_string(),
                file_size: 100,
                last_modified: 0,
                creation_date: 0,
                file_hash: "h".to_string(),
                folder_tags: tags.iter().map(|s| s.to_string()).collect(),
                inferred_tags: None,
                document_summary: None,
                detected_entities: None,
            },
            embedding: None,
            score: Some(0.9),
        }
    }

    #[test]
    fn test_low_mission_cannot_read_high_or_critical() {
        let low_acl = MissionAclContext {
            mission_id: "m-1".to_string(),
            actor_name: "agent-std".to_string(),
            max_sensitivity: "low".to_string(),
            allowed_domains: vec![],
            allowed_scopes: vec![],
        };

        let pub_chunk = sample_chunk("/docs/public/guide.md", &["sensitivity:low"]);
        let high_chunk = sample_chunk("/docs/runbooks/prod.md", &["sensitivity:high"]);
        let crit_chunk = sample_chunk("/docs/secrets/vault.md", &[]);

        assert!(low_acl.permits_chunk(&pub_chunk));
        assert!(!low_acl.permits_chunk(&high_chunk));
        assert!(!low_acl.permits_chunk(&crit_chunk));
    }

    #[test]
    fn test_domain_and_scope_isolation() {
        let acl = MissionAclContext {
            mission_id: "m-2".to_string(),
            actor_name: "agent-finops".to_string(),
            max_sensitivity: "high".to_string(),
            allowed_domains: vec!["finops".to_string()],
            allowed_scopes: vec!["docs".to_string()],
        };

        let ok_chunk = sample_chunk("/docs/finops/report.md", &["sensitivity:high", "finops"]);
        let wrong_domain = sample_chunk("/docs/hr/salaries.md", &["sensitivity:high", "hr"]);

        assert!(acl.permits_chunk(&ok_chunk));
        assert!(!acl.permits_chunk(&wrong_domain));
    }

    #[test]
    fn test_cache_scope_hash_separates_sensitivity_levels() {
        let a = MissionAclContext {
            mission_id: "m-1".to_string(),
            actor_name: "a".to_string(),
            max_sensitivity: "low".to_string(),
            allowed_domains: vec![],
            allowed_scopes: vec![],
        };
        let b = MissionAclContext {
            max_sensitivity: "high".to_string(),
            ..a.clone()
        };
        assert_ne!(a.cache_scope_hash(), b.cache_scope_hash());
    }
}
