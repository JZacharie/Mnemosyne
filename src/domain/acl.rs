use crate::domain::entities::DocumentChunk;
use crate::domain::outbox::RlsSessionContext;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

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

    pub fn as_sql_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Critical => "critical",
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

    /// Returns the Section 9 sensitivity labels permitted by this rank (for `memory_facts` / Qdrant / Memgraph).
    pub fn allowed_role_levels(self) -> Vec<&'static str> {
        match self {
            Self::Low => vec!["public", "low"],
            Self::Medium => vec!["public", "low", "standard", "internal", "medium"],
            Self::High => vec![
                "public",
                "low",
                "standard",
                "internal",
                "medium",
                "sensitive",
                "confidential",
                "high",
            ],
            Self::Critical => vec![
                "public",
                "low",
                "standard",
                "internal",
                "medium",
                "sensitive",
                "confidential",
                "high",
                "critical",
                "secret",
                "restricted",
            ],
        }
    }
}

/// Canonical Section 9 sensitivity classification matching `008_transactional_outbox_rls.sql`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SensitivityLevel {
    Public = 0,
    Standard = 1,
    Sensitive = 2,
    Confidential = 3,
}

impl SensitivityLevel {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "public" | "low" => Some(Self::Public),
            "standard" | "internal" | "medium" => Some(Self::Standard),
            "sensitive" | "high" => Some(Self::Sensitive),
            "confidential" | "critical" | "secret" | "restricted" => Some(Self::Confidential),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::Standard => "standard",
            Self::Sensitive => "sensitive",
            Self::Confidential => "confidential",
        }
    }

    pub fn to_rank(self) -> SensitivityRank {
        match self {
            Self::Public => SensitivityRank::Low,
            Self::Standard => SensitivityRank::Medium,
            Self::Sensitive => SensitivityRank::High,
            Self::Confidential => SensitivityRank::Critical,
        }
    }
}

/// Canonical Section 9 CoALA memory tier matching `memory_audit_log.memory_tier` CHECK constraint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryTier {
    Working,
    Episodic,
    Semantic,
    Decisional,
    Procedural,
}

impl MemoryTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Working => "working",
            Self::Episodic => "episodic",
            Self::Semantic => "semantic",
            Self::Decisional => "decisional",
            Self::Procedural => "procedural",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "working" => Some(Self::Working),
            "episodic" => Some(Self::Episodic),
            "semantic" | "global" | "org_context" | "org-context" => Some(Self::Semantic),
            "decisional" | "decision" | "adr" => Some(Self::Decisional),
            "procedural" | "skill" => Some(Self::Procedural),
            _ => None,
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AclError {
    #[error("Missing required header X-S9-Tenant-Id")]
    MissingTenantId,
    #[error("Missing required header X-S9-Mission-Id")]
    MissingMissionId,
    #[error("Missing required header X-S9-Acl-Roles")]
    MissingAclRoles,
    #[error("Invalid ACL context: {0}")]
    Invalid(String),
    #[error("Requested ACL scope exceeds authorized context: {0}")]
    PrivilegeEscalation(String),
}

impl AclError {
    pub fn is_unauthenticated(&self) -> bool {
        matches!(
            self,
            Self::MissingTenantId | Self::MissingMissionId | Self::MissingAclRoles
        )
    }
}

fn is_safe_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':'))
}

fn normalize_roles(raw_roles: Vec<String>) -> Result<Vec<String>, AclError> {
    let mut roles: Vec<String> = raw_roles
        .into_iter()
        .flat_map(|entry| {
            entry
                .split(',')
                .map(|r| r.trim().to_ascii_lowercase())
                .collect::<Vec<_>>()
        })
        .filter(|r| !r.is_empty())
        .collect();

    if roles.is_empty() {
        return Err(AclError::MissingAclRoles);
    }

    for role in &roles {
        if !is_safe_identifier(role) {
            return Err(AclError::Invalid(format!("unsafe role token '{}'", role)));
        }
    }

    roles.sort();
    roles.dedup();
    Ok(roles)
}

fn derive_max_rank_from_roles(roles: &[String]) -> SensitivityRank {
    // Fail-closed: if no recognized sensitivity role is present, default to Low.
    let mut max: Option<SensitivityRank> = None;
    for role in roles {
        if let Some(rank) = SensitivityRank::parse(role) {
            max = Some(max.map_or(rank, |prev| prev.max(rank)));
        }
    }
    max.unwrap_or(SensitivityRank::Low)
}

/// Mandatory upstream ACL/RBAC context required by all 4-DB Hybrid RAG repositories.
///
/// Enforced at compile time across `VectorStore`, `GraphRepository`, `CacheRepository`,
/// and PostgreSQL RLS session transactions (`SET LOCAL s9.tenant_id` / `s9.acl_roles`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AclContext {
    pub tenant_id: String,
    pub mission_id: String,
    pub actor_id: String,
    pub acl_roles: Vec<String>,
    pub max_sensitivity: SensitivityRank,
    #[serde(default)]
    pub allowed_domains: Vec<String>,
    #[serde(default)]
    pub allowed_scopes: Vec<String>,
}

impl AclContext {
    pub fn new(
        tenant_id: impl Into<String>,
        mission_id: impl Into<String>,
        actor_id: impl Into<String>,
        acl_roles: Vec<String>,
        allowed_domains: Vec<String>,
        allowed_scopes: Vec<String>,
    ) -> Result<Self, AclError> {
        let tenant = tenant_id.into().trim().to_string();
        if tenant.is_empty() {
            return Err(AclError::MissingTenantId);
        }
        if !is_safe_identifier(&tenant) {
            return Err(AclError::Invalid(format!("unsafe tenant_id '{}'", tenant)));
        }

        let mission = mission_id.into().trim().to_string();
        if mission.is_empty() {
            return Err(AclError::MissingMissionId);
        }
        if !is_safe_identifier(&mission) {
            return Err(AclError::Invalid(format!(
                "unsafe mission_id '{}'",
                mission
            )));
        }

        let actor_raw = actor_id.into().trim().to_string();
        let actor = if actor_raw.is_empty() {
            "unknown".to_string()
        } else if !is_safe_identifier(&actor_raw) {
            return Err(AclError::Invalid(format!(
                "unsafe actor_id '{}'",
                actor_raw
            )));
        } else {
            actor_raw
        };

        let roles = normalize_roles(acl_roles)?;
        let max_sensitivity = derive_max_rank_from_roles(&roles);

        let mut domains: Vec<String> = allowed_domains
            .into_iter()
            .flat_map(|s| {
                s.split(',')
                    .map(|v| v.trim().to_ascii_lowercase())
                    .collect::<Vec<_>>()
            })
            .filter(|v| !v.is_empty())
            .collect();
        domains.sort();
        domains.dedup();

        let mut scopes: Vec<String> = allowed_scopes
            .into_iter()
            .flat_map(|s| {
                s.split(',')
                    .map(|v| v.trim().to_ascii_lowercase())
                    .collect::<Vec<_>>()
            })
            .filter(|v| !v.is_empty())
            .collect();
        scopes.sort();
        scopes.dedup();

        Ok(Self {
            tenant_id: tenant,
            mission_id: mission,
            actor_id: actor,
            acl_roles: roles,
            max_sensitivity,
            allowed_domains: domains,
            allowed_scopes: scopes,
        })
    }

    pub fn from_raw_headers(
        tenant_id: Option<&str>,
        mission_id: Option<&str>,
        acl_roles: Option<&str>,
        actor_id: Option<&str>,
        allowed_domains: Option<&str>,
        allowed_scopes: Option<&str>,
    ) -> Result<Self, AclError> {
        let tenant = tenant_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or(AclError::MissingTenantId)?;
        let mission = mission_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or(AclError::MissingMissionId)?;
        let roles_raw = acl_roles
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or(AclError::MissingAclRoles)?;
        let actor = actor_id.unwrap_or("unknown");
        let domains = allowed_domains
            .map(|s| vec![s.to_string()])
            .unwrap_or_default();
        let scopes = allowed_scopes
            .map(|s| vec![s.to_string()])
            .unwrap_or_default();

        Self::new(
            tenant,
            mission,
            actor,
            vec![roles_raw.to_string()],
            domains,
            scopes,
        )
    }

    pub fn from_mission_acl(
        mission: &MissionAclContext,
        tenant_id: impl Into<String>,
    ) -> Result<Self, AclError> {
        let sens = mission.max_sensitivity.trim().to_ascii_lowercase();
        let roles = match SensitivityRank::parse(&sens) {
            Some(SensitivityRank::Low) => vec!["public".to_string()],
            Some(SensitivityRank::Medium) => vec!["standard".to_string(), "public".to_string()],
            Some(SensitivityRank::High) => vec![
                "sensitive".to_string(),
                "standard".to_string(),
                "public".to_string(),
            ],
            Some(SensitivityRank::Critical) => vec![
                "confidential".to_string(),
                "critical".to_string(),
                "sensitive".to_string(),
                "standard".to_string(),
                "public".to_string(),
            ],
            None => vec!["public".to_string()],
        };
        Self::new(
            tenant_id,
            mission.mission_id.clone(),
            mission.actor_name.clone(),
            roles,
            mission.allowed_domains.clone(),
            mission.allowed_scopes.clone(),
        )
    }

    /// Validates that a body-supplied `MissionAclContext` does NOT escalate beyond this
    /// authenticated header `AclContext`, returning the narrowed effective context.
    pub fn narrow_with_mission(&self, requested: &MissionAclContext) -> Result<Self, AclError> {
        let req_rank = requested.max_rank();
        if req_rank > self.max_sensitivity {
            return Err(AclError::PrivilegeEscalation(format!(
                "requested max_sensitivity {:?} exceeds authorized {:?}",
                req_rank, self.max_sensitivity
            )));
        }

        let effective_domains = if self.allowed_domains.is_empty() {
            requested
                .allowed_domains
                .iter()
                .map(|d| d.trim().to_ascii_lowercase())
                .filter(|d| !d.is_empty())
                .collect()
        } else if requested.allowed_domains.is_empty() {
            self.allowed_domains.clone()
        } else {
            let intersection: Vec<String> = requested
                .allowed_domains
                .iter()
                .map(|d| d.trim().to_ascii_lowercase())
                .filter(|d| self.allowed_domains.contains(d))
                .collect();
            if intersection.is_empty() {
                return Err(AclError::PrivilegeEscalation(
                    "requested allowed_domains outside authorized domains".to_string(),
                ));
            }
            intersection
        };

        let effective_scopes = if self.allowed_scopes.is_empty() {
            requested
                .allowed_scopes
                .iter()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect()
        } else if requested.allowed_scopes.is_empty() {
            self.allowed_scopes.clone()
        } else {
            let intersection: Vec<String> = requested
                .allowed_scopes
                .iter()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| self.allowed_scopes.contains(s))
                .collect();
            if intersection.is_empty() {
                return Err(AclError::PrivilegeEscalation(
                    "requested allowed_scopes outside authorized scopes".to_string(),
                ));
            }
            intersection
        };

        let mut narrowed = self.clone();
        narrowed.max_sensitivity = req_rank;
        narrowed.allowed_domains = effective_domains;
        narrowed.allowed_scopes = effective_scopes;
        narrowed.allowed_domains.sort();
        narrowed.allowed_domains.dedup();
        narrowed.allowed_scopes.sort();
        narrowed.allowed_scopes.dedup();
        Ok(narrowed)
    }

    pub fn to_rls_context(&self) -> Result<RlsSessionContext, String> {
        RlsSessionContext::new(self.tenant_id.clone(), self.acl_roles.clone())
    }

    pub fn to_mission_acl(&self) -> MissionAclContext {
        MissionAclContext {
            mission_id: self.mission_id.clone(),
            actor_name: self.actor_id.clone(),
            max_sensitivity: self.max_sensitivity.as_sql_str().to_string(),
            allowed_domains: self.allowed_domains.clone(),
            allowed_scopes: self.allowed_scopes.clone(),
        }
    }

    pub fn allowed_sql_levels(&self) -> Vec<&'static str> {
        self.max_sensitivity.allowed_sql_levels()
    }

    pub fn allowed_role_levels(&self) -> Vec<&'static str> {
        self.max_sensitivity.allowed_role_levels()
    }

    pub fn permits_sensitivity(&self, level: &str) -> bool {
        let item_rank = SensitivityRank::parse(level).unwrap_or(SensitivityRank::Critical);
        item_rank <= self.max_sensitivity
    }

    pub fn permits_chunk(&self, chunk: &DocumentChunk) -> bool {
        self.to_mission_acl().permits_chunk(chunk)
    }

    pub fn permits_graph_node(
        &self,
        node_tenant_id: &str,
        node_sensitivity: &str,
        node_roles: &[String],
    ) -> bool {
        if node_tenant_id != self.tenant_id {
            return false;
        }
        if !self.permits_sensitivity(node_sensitivity) {
            return false;
        }
        if node_roles.is_empty() {
            return true;
        }
        node_roles.iter().any(|nr| {
            let nrl = nr.trim().to_ascii_lowercase();
            self.acl_roles.iter().any(|r| r == &nrl)
        })
    }

    /// Deterministic SHA-256 ACL boundary hash used to namespace Redis cache keys and audit logs.
    pub fn acl_hash(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(self.tenant_id.as_bytes());
        hasher.update(b"|");
        hasher.update(format!("{:?}", self.max_sensitivity).as_bytes());
        hasher.update(b"|");
        hasher.update(self.acl_roles.join(",").as_bytes());
        hasher.update(b"|");
        hasher.update(self.allowed_domains.join(",").as_bytes());
        hasher.update(b"|");
        hasher.update(self.allowed_scopes.join(",").as_bytes());
        hex::encode(hasher.finalize())[..16].to_string()
    }

    /// Deterministic Redis cache key partitioned by tenant and ACL hash.
    pub fn redis_cache_key(&self, query_hash: &str) -> String {
        format!(
            "s9:rag:cache:{}:{}:{}",
            self.tenant_id,
            self.acl_hash(),
            query_hash
        )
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

    #[test]
    fn test_acl_context_fail_closed_header_validation() {
        assert_eq!(
            AclContext::from_raw_headers(None, Some("m-1"), Some("standard"), None, None, None)
                .unwrap_err(),
            AclError::MissingTenantId
        );
        assert_eq!(
            AclContext::from_raw_headers(
                Some("section9"),
                None,
                Some("standard"),
                None,
                None,
                None
            )
            .unwrap_err(),
            AclError::MissingMissionId
        );
        assert_eq!(
            AclContext::from_raw_headers(Some("section9"), Some("m-1"), None, None, None, None)
                .unwrap_err(),
            AclError::MissingAclRoles
        );
        assert!(AclContext::from_raw_headers(
            Some("section9"),
            Some("m-1"),
            Some("standard; DROP TABLE"),
            None,
            None,
            None
        )
        .is_err());
        assert!(AclError::MissingAclRoles.is_unauthenticated());
    }

    #[test]
    fn test_t_p3_01_no_privilege_escalation_and_isolation() {
        let std_acl = AclContext::from_raw_headers(
            Some("section9"),
            Some("m-20261224-0001"),
            Some("standard,public"),
            Some("agent-std"),
            Some("infra,ops"),
            Some("docs"),
        )
        .unwrap();

        assert!(!std_acl.permits_sensitivity("confidential"));
        assert!(!std_acl.permits_sensitivity("sensitive"));
        assert!(std_acl.permits_sensitivity("standard"));
        assert!(std_acl.permits_sensitivity("public"));

        let escalate = MissionAclContext {
            mission_id: "m-20261224-0001".to_string(),
            actor_name: "agent-std".to_string(),
            max_sensitivity: "confidential".to_string(),
            allowed_domains: vec!["infra".to_string()],
            allowed_scopes: vec!["docs".to_string()],
        };
        assert!(matches!(
            std_acl.narrow_with_mission(&escalate),
            Err(AclError::PrivilegeEscalation(_))
        ));

        let valid_narrow = MissionAclContext {
            max_sensitivity: "public".to_string(),
            ..escalate
        };
        let narrowed = std_acl.narrow_with_mission(&valid_narrow).unwrap();
        assert_eq!(narrowed.max_sensitivity, SensitivityRank::Low);
        assert_eq!(narrowed.allowed_domains, vec!["infra"]);
        assert_ne!(std_acl.acl_hash(), narrowed.acl_hash());
    }

    #[test]
    fn test_t_p3_02_memory_tier_separation() {
        assert_eq!(MemoryTier::parse("episodic").unwrap().as_str(), "episodic");
        assert_eq!(
            MemoryTier::parse("decisional").unwrap().as_str(),
            "decisional"
        );
        assert_eq!(MemoryTier::parse("global").unwrap().as_str(), "semantic");
        assert_eq!(
            MemoryTier::parse("org_context").unwrap().as_str(),
            "semantic"
        );
        assert_eq!(MemoryTier::parse("working").unwrap().as_str(), "working");
        assert_eq!(
            MemoryTier::parse("procedural").unwrap().as_str(),
            "procedural"
        );
        assert!(MemoryTier::parse("unknown_tier").is_none());
    }

    #[test]
    fn test_t_p3_01_graph_node_and_redis_cache_isolation() {
        let std_acl = AclContext::from_raw_headers(
            Some("section9"),
            Some("m-1"),
            Some("standard,public"),
            Some("agent-a"),
            None,
            None,
        )
        .unwrap();
        let conf_acl = AclContext::from_raw_headers(
            Some("section9"),
            Some("m-2"),
            Some("confidential,standard,public"),
            Some("agent-b"),
            None,
            None,
        )
        .unwrap();

        assert!(!std_acl.permits_graph_node("section9", "confidential", &["confidential".into()]));
        assert!(!std_acl.permits_graph_node("other-tenant", "public", &["public".into()]));
        assert!(std_acl.permits_graph_node("section9", "standard", &["standard".into()]));
        assert!(conf_acl.permits_graph_node("section9", "confidential", &["confidential".into()]));
        assert_ne!(
            std_acl.redis_cache_key("q123"),
            conf_acl.redis_cache_key("q123")
        );
    }
}
