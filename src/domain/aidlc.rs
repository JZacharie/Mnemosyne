use crate::domain::governance::validate_in;
use anyhow::{bail, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const VALID_AIDLC_PHASES: &[&str] = &[
    "initialization",
    "ideation",
    "inception",
    "construction",
    "operations",
];

pub const VALID_WORKFLOW_STATUSES: &[&str] =
    &["active", "paused", "completed", "failed", "cancelled"];

pub const VALID_UNIT_TYPES: &[&str] = &["unit_of_work", "bolt"];

pub const VALID_UNIT_STATUSES: &[&str] = &[
    "pending",
    "in_progress",
    "in_review",
    "completed",
    "blocked",
    "failed",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AidlcWorkflow {
    pub id: i64,
    pub name: String,
    pub description: Option<String>,
    pub current_phase: String,
    pub status: String,
    pub shared_context: Value,
    pub target_repo: Option<String>,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWorkflowRequest {
    pub name: String,
    pub description: Option<String>,
    pub current_phase: Option<String>,
    pub status: Option<String>,
    pub shared_context: Option<Value>,
    pub target_repo: Option<String>,
    pub created_by: Option<String>,
}

impl CreateWorkflowRequest {
    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            bail!("Workflow name cannot be empty");
        }
        if let Some(ref phase) = self.current_phase {
            validate_in(phase, VALID_AIDLC_PHASES, "current_phase")?;
        }
        if let Some(ref status) = self.status {
            validate_in(status, VALID_WORKFLOW_STATUSES, "status")?;
        }
        Ok(())
    }

    pub fn resolved_phase(&self) -> &str {
        self.current_phase.as_deref().unwrap_or("initialization")
    }

    pub fn resolved_status(&self) -> &str {
        self.status.as_deref().unwrap_or("active")
    }

    pub fn resolved_shared_context(&self) -> Value {
        self.shared_context
            .clone()
            .unwrap_or_else(|| Value::Object(serde_json::Map::new()))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateWorkflowRequest {
    pub name: Option<String>,
    pub description: Option<String>,
    pub current_phase: Option<String>,
    pub status: Option<String>,
    pub shared_context: Option<Value>,
    pub target_repo: Option<String>,
}

impl UpdateWorkflowRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(ref name) = self.name {
            if name.trim().is_empty() {
                bail!("Workflow name cannot be empty");
            }
        }
        if let Some(ref phase) = self.current_phase {
            validate_in(phase, VALID_AIDLC_PHASES, "current_phase")?;
        }
        if let Some(ref status) = self.status {
            validate_in(status, VALID_WORKFLOW_STATUSES, "status")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AidlcUnit {
    pub id: i64,
    pub workflow_id: i64,
    pub name: String,
    pub description: Option<String>,
    pub unit_type: String,
    pub status: String,
    pub acceptance_criteria: Value,
    pub artifacts: Value,
    pub assigned_actor: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateUnitRequest {
    pub name: String,
    pub description: Option<String>,
    pub unit_type: Option<String>,
    pub status: Option<String>,
    pub acceptance_criteria: Option<Value>,
    pub artifacts: Option<Value>,
    pub assigned_actor: Option<String>,
}

impl CreateUnitRequest {
    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            bail!("Unit name cannot be empty");
        }
        if let Some(ref unit_type) = self.unit_type {
            validate_in(unit_type, VALID_UNIT_TYPES, "unit_type")?;
        }
        if let Some(ref status) = self.status {
            validate_in(status, VALID_UNIT_STATUSES, "status")?;
        }
        Ok(())
    }

    pub fn resolved_unit_type(&self) -> &str {
        self.unit_type.as_deref().unwrap_or("unit_of_work")
    }

    pub fn resolved_status(&self) -> &str {
        self.status.as_deref().unwrap_or("pending")
    }

    pub fn resolved_acceptance_criteria(&self) -> Value {
        self.acceptance_criteria
            .clone()
            .unwrap_or_else(|| Value::Array(vec![]))
    }

    pub fn resolved_artifacts(&self) -> Value {
        self.artifacts
            .clone()
            .unwrap_or_else(|| Value::Array(vec![]))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateUnitRequest {
    pub name: Option<String>,
    pub description: Option<String>,
    pub unit_type: Option<String>,
    pub status: Option<String>,
    pub acceptance_criteria: Option<Value>,
    pub artifacts: Option<Value>,
    pub assigned_actor: Option<String>,
}

impl UpdateUnitRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(ref name) = self.name {
            if name.trim().is_empty() {
                bail!("Unit name cannot be empty");
            }
        }
        if let Some(ref unit_type) = self.unit_type {
            validate_in(unit_type, VALID_UNIT_TYPES, "unit_type")?;
        }
        if let Some(ref status) = self.status {
            validate_in(status, VALID_UNIT_STATUSES, "status")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AidlcAuditEntry {
    pub id: i64,
    pub workflow_id: i64,
    pub unit_id: Option<i64>,
    pub actor_name: String,
    pub phase: String,
    pub event_type: String,
    pub prompt_hash: Option<String>,
    pub decision: Option<String>,
    pub approved_by: Option<String>,
    pub trace_id: Option<String>,
    pub metadata: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateAuditEntryRequest {
    pub workflow_id: i64,
    pub unit_id: Option<i64>,
    pub actor_name: String,
    pub phase: String,
    pub event_type: String,
    pub prompt_hash: Option<String>,
    pub decision: Option<String>,
    pub approved_by: Option<String>,
    pub trace_id: Option<String>,
    pub metadata: Option<Value>,
}

impl CreateAuditEntryRequest {
    pub fn validate(&self) -> Result<()> {
        if self.actor_name.trim().is_empty() {
            bail!("actor_name cannot be empty");
        }
        validate_in(&self.phase, VALID_AIDLC_PHASES, "phase")?;
        if self.event_type.trim().is_empty() {
            bail!("event_type cannot be empty");
        }
        Ok(())
    }

    pub fn resolved_metadata(&self) -> Value {
        self.metadata
            .clone()
            .unwrap_or_else(|| Value::Object(serde_json::Map::new()))
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AuditFilter {
    pub workflow_id: Option<i64>,
    pub unit_id: Option<i64>,
    pub actor_name: Option<String>,
    pub phase: Option<String>,
    pub event_type: Option<String>,
    pub trace_id: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AidlcMarkdownExport {
    pub workflow_id: i64,
    pub aidlc_state_md: String,
    pub audit_md: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_create_workflow_request_validation() {
        let valid = CreateWorkflowRequest {
            name: "aidlc-mnemosyne-68".to_string(),
            description: Some("Persist AI-DLC lifecycle".to_string()),
            current_phase: Some("inception".to_string()),
            status: Some("active".to_string()),
            shared_context: Some(json!({"branch": "feat/issue-68"})),
            target_repo: Some("JZacharie/Mnemosyne".to_string()),
            created_by: Some("kusanagi".to_string()),
        };
        assert!(valid.validate().is_ok());

        let empty_name = CreateWorkflowRequest {
            name: "   ".to_string(),
            ..valid.clone()
        };
        assert!(empty_name.validate().is_err());

        let bad_phase = CreateWorkflowRequest {
            current_phase: Some("deployment".to_string()),
            ..valid.clone()
        };
        assert!(bad_phase.validate().is_err());

        let bad_status = CreateWorkflowRequest {
            status: Some("archived".to_string()),
            ..valid
        };
        assert!(bad_status.validate().is_err());
    }

    #[test]
    fn test_create_unit_request_validation() {
        let valid = CreateUnitRequest {
            name: "unit-01-migration".to_string(),
            description: Some("Add SQL migration 005".to_string()),
            unit_type: Some("bolt".to_string()),
            status: Some("in_progress".to_string()),
            acceptance_criteria: Some(json!(["Migration applies cleanly"])),
            artifacts: Some(json!(["migrations/005_aidlc_lifecycle.sql"])),
            assigned_actor: Some("batou".to_string()),
        };
        assert!(valid.validate().is_ok());

        let bad_type = CreateUnitRequest {
            unit_type: Some("epic".to_string()),
            ..valid.clone()
        };
        assert!(bad_type.validate().is_err());

        let bad_status = CreateUnitRequest {
            status: Some("done".to_string()),
            ..valid
        };
        assert!(bad_status.validate().is_err());
    }

    #[test]
    fn test_create_audit_entry_request_validation() {
        let valid = CreateAuditEntryRequest {
            workflow_id: 1,
            unit_id: Some(2),
            actor_name: "kusanagi".to_string(),
            phase: "construction".to_string(),
            event_type: "human_approval".to_string(),
            prompt_hash: Some("sha256:abc123".to_string()),
            decision: Some("approved".to_string()),
            approved_by: Some("joseph".to_string()),
            trace_id: Some("trace-xyz".to_string()),
            metadata: Some(json!({"pr": 69})),
        };
        assert!(valid.validate().is_ok());

        let empty_actor = CreateAuditEntryRequest {
            actor_name: "".to_string(),
            ..valid.clone()
        };
        assert!(empty_actor.validate().is_err());

        let bad_phase = CreateAuditEntryRequest {
            phase: "unknown".to_string(),
            ..valid.clone()
        };
        assert!(bad_phase.validate().is_err());

        let empty_event = CreateAuditEntryRequest {
            event_type: "  ".to_string(),
            ..valid
        };
        assert!(empty_event.validate().is_err());
    }
}
