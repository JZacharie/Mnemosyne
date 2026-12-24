pub use crate::domain::acl::{
    AclContext, AclError, MemoryTier, MissionAclContext, SensitivityLevel, SensitivityRank,
};
use anyhow::{bail, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const VALID_ACTOR_TYPES: &[&str] = &["agent", "orchestrator", "gateway", "monitor", "sonde"];
pub const VALID_ACTOR_STATUSES: &[&str] = &["active", "inactive", "degraded"];
pub const VALID_SENSITIVITY_LEVELS: &[&str] = &["low", "medium", "high", "critical"];
pub const VALID_RULE_STATUSES: &[&str] = &["active", "inactive", "deprecated"];
pub const VALID_DECISION_TYPES: &[&str] = &[
    "create_agent",
    "upgrade_agent",
    "deprecate_agent",
    "add_capability",
    "remove_capability",
    "SIT",
    "routing_change",
];
pub const VALID_DECISION_STATUSES: &[&str] = &["pending", "approved", "rejected", "executed"];

pub fn validate_in(value: &str, allowed: &[&str], field: &str) -> Result<()> {
    if allowed.contains(&value) {
        Ok(())
    } else {
        bail!(
            "Invalid {} '{}': expected one of [{}]",
            field,
            value,
            allowed.join(", ")
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperationalActor {
    pub id: i64,
    pub name: String,
    pub actor_type: String,
    pub url: Option<String>,
    pub status: String,
    pub version: Option<String>,
    pub sensitivity_level: String,
    pub capabilities: Value,
    pub registered_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertActorRequest {
    pub name: String,
    pub actor_type: String,
    pub url: Option<String>,
    pub status: Option<String>,
    pub version: Option<String>,
    pub sensitivity_level: Option<String>,
    pub capabilities: Option<Value>,
}

impl UpsertActorRequest {
    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            bail!("Actor name cannot be empty");
        }
        validate_in(&self.actor_type, VALID_ACTOR_TYPES, "actor_type")?;
        if let Some(ref s) = self.status {
            validate_in(s, VALID_ACTOR_STATUSES, "status")?;
        }
        if let Some(ref lvl) = self.sensitivity_level {
            validate_in(lvl, VALID_SENSITIVITY_LEVELS, "sensitivity_level")?;
        }
        Ok(())
    }

    pub fn resolved_status(&self) -> &str {
        self.status.as_deref().unwrap_or("active")
    }

    pub fn resolved_sensitivity(&self) -> &str {
        self.sensitivity_level.as_deref().unwrap_or("medium")
    }

    pub fn resolved_capabilities(&self) -> Value {
        self.capabilities
            .clone()
            .unwrap_or_else(|| Value::Array(vec![]))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BusinessRule {
    pub id: i64,
    pub name: String,
    pub description: Option<String>,
    pub rule_type: String,
    pub conditions: Value,
    pub status: String,
    pub issued_by: Option<String>,
    pub issued_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateRuleRequest {
    pub name: String,
    pub description: Option<String>,
    pub rule_type: String,
    pub conditions: Option<Value>,
    pub status: Option<String>,
    pub issued_by: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
}

impl CreateRuleRequest {
    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            bail!("Rule name cannot be empty");
        }
        if self.rule_type.trim().is_empty() {
            bail!("rule_type cannot be empty");
        }
        if let Some(ref s) = self.status {
            validate_in(s, VALID_RULE_STATUSES, "status")?;
        }
        Ok(())
    }

    pub fn resolved_status(&self) -> &str {
        self.status.as_deref().unwrap_or("active")
    }

    pub fn resolved_conditions(&self) -> Value {
        self.conditions
            .clone()
            .unwrap_or_else(|| Value::Object(serde_json::Map::new()))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateRuleRequest {
    pub description: Option<String>,
    pub rule_type: Option<String>,
    pub conditions: Option<Value>,
    pub status: Option<String>,
    pub issued_by: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
}

impl UpdateRuleRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(ref rt) = self.rule_type {
            if rt.trim().is_empty() {
                bail!("rule_type cannot be empty");
            }
        }
        if let Some(ref s) = self.status {
            validate_in(s, VALID_RULE_STATUSES, "status")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionalCapability {
    pub id: i64,
    pub actor_id: i64,
    pub capability_name: String,
    pub description: Option<String>,
    pub parameters: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CapabilitySpec {
    pub capability_name: String,
    pub description: Option<String>,
    pub parameters: Value,
}

/// Extracts structured capability definitions from an actor's `capabilities` JSONB array.
/// Supports both string entries (`"semantic_search"`) and object entries
/// (`{"name": "semantic_search", "description": "...", "parameters": {...}}`).
pub fn extract_capability_specs(capabilities: &Value) -> Vec<CapabilitySpec> {
    let Some(items) = capabilities.as_array() else {
        return vec![];
    };

    items
        .iter()
        .filter_map(|item| match item {
            Value::String(name) if !name.trim().is_empty() => Some(CapabilitySpec {
                capability_name: name.trim().to_string(),
                description: None,
                parameters: Value::Object(serde_json::Map::new()),
            }),
            Value::Object(map) => {
                let name = map
                    .get("capability_name")
                    .or_else(|| map.get("name"))
                    .and_then(|v| v.as_str())?
                    .trim();
                if name.is_empty() {
                    return None;
                }
                let description = map
                    .get("description")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                let parameters = map
                    .get("parameters")
                    .cloned()
                    .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
                Some(CapabilitySpec {
                    capability_name: name.to_string(),
                    description,
                    parameters,
                })
            }
            _ => None,
        })
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvolutionDecision {
    pub id: i64,
    pub decision_type: String,
    pub actor_id: Option<i64>,
    pub description: String,
    pub rationale: Option<String>,
    pub wave: Option<String>,
    pub status: String,
    pub decided_at: DateTime<Utc>,
    pub decided_by: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateDecisionRequest {
    pub decision_type: String,
    pub actor_id: Option<i64>,
    pub description: String,
    pub rationale: Option<String>,
    pub wave: Option<String>,
    pub status: Option<String>,
    pub decided_by: Option<String>,
}

impl CreateDecisionRequest {
    pub fn validate(&self) -> Result<()> {
        validate_in(&self.decision_type, VALID_DECISION_TYPES, "decision_type")?;
        if self.description.trim().is_empty() {
            bail!("Decision description cannot be empty");
        }
        if let Some(ref s) = self.status {
            validate_in(s, VALID_DECISION_STATUSES, "status")?;
        }
        Ok(())
    }

    pub fn resolved_status(&self) -> &str {
        self.status.as_deref().unwrap_or("pending")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecisionReviewRequest {
    pub decided_by: String,
    #[serde(alias = "rationale")]
    pub reason: Option<String>,
}

impl DecisionReviewRequest {
    pub fn validate(&self) -> Result<()> {
        if self.decided_by.trim().is_empty() {
            bail!("decided_by cannot be empty");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecisionTransitionError {
    NotFound,
    InvalidState(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PolicyEvaluation {
    pub sensitivity_level: String,
    pub allowed: bool,
    pub requires_human_gate: bool,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilitySearchResult {
    pub actor_id: i64,
    pub actor_name: String,
    pub capability_name: String,
    pub description: Option<String>,
    pub parameters: Value,
    pub score: f32,
    pub sensitivity_level: String,
    pub allowed: bool,
    pub requires_human_gate: bool,
    pub reason: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_upsert_actor_request_validation() {
        let valid = UpsertActorRequest {
            name: "tachikoma-1".to_string(),
            actor_type: "agent".to_string(),
            url: Some("http://tachikoma:8080".to_string()),
            status: Some("active".to_string()),
            version: Some("1.0.0".to_string()),
            sensitivity_level: Some("high".to_string()),
            capabilities: Some(json!(["recon", "intercept"])),
        };
        assert!(valid.validate().is_ok());

        let bad_type = UpsertActorRequest {
            actor_type: "unknown".to_string(),
            ..valid.clone()
        };
        assert!(bad_type.validate().is_err());

        let bad_sensitivity = UpsertActorRequest {
            sensitivity_level: Some("extreme".to_string()),
            ..valid
        };
        assert!(bad_sensitivity.validate().is_err());
    }

    #[test]
    fn test_create_decision_request_validation() {
        let valid = CreateDecisionRequest {
            decision_type: "SIT".to_string(),
            actor_id: Some(1),
            description: "Deploy Wave 1 memory".to_string(),
            rationale: Some("Strategic memory foundation".to_string()),
            wave: Some("wave-1".to_string()),
            status: Some("approved".to_string()),
            decided_by: Some("kusanagi".to_string()),
        };
        assert!(valid.validate().is_ok());

        let invalid_type = CreateDecisionRequest {
            decision_type: "invalid_op".to_string(),
            ..valid
        };
        assert!(invalid_type.validate().is_err());
    }

    #[test]
    fn test_extract_capability_specs_mixed() {
        let raw = json!([
            "semantic_search",
            {"name": "rerank", "description": "Cross-encoder reranking", "parameters": {"top_n": 5}},
            {"capability_name": "ocr", "description": "Extract text from PDFs"},
            ""
        ]);
        let specs = extract_capability_specs(&raw);
        assert_eq!(specs.len(), 3);
        assert_eq!(specs[0].capability_name, "semantic_search");
        assert_eq!(specs[1].capability_name, "rerank");
        assert_eq!(
            specs[1].description.as_deref(),
            Some("Cross-encoder reranking")
        );
        assert_eq!(specs[2].capability_name, "ocr");
    }
}
