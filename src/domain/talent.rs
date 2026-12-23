use crate::domain::governance::{validate_in, VALID_SENSITIVITY_LEVELS};
use anyhow::{bail, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const VALID_SKILL_KINDS: &[&str] = &["mcp", "script", "runbook", "linter", "prompt"];
pub const VALID_SKILL_STATUSES: &[&str] = &["active", "deprecated"];
pub const VALID_CONTRACT_STATUSES: &[&str] =
    &["pending", "active", "completed", "failed", "cancelled"];

pub const SQUAD_NS_STANDARD: &str = "s9-squad-standard";
pub const SQUAD_NS_SENSITIVE: &str = "s9-squad-sensitive";

/// Maps a sensitivity level (`low|medium|high|critical`) to its isolated Kubernetes execution namespace.
pub fn resolve_execution_namespace(sensitivity_level: &str) -> &'static str {
    match sensitivity_level.trim().to_ascii_lowercase().as_str() {
        "high" | "critical" => SQUAD_NS_SENSITIVE,
        _ => SQUAD_NS_STANDARD,
    }
}

/// Computes an updated rolling proficiency score (0.0..=100.0) using a weighted moving average.
pub fn compute_updated_proficiency_score(
    current_score: f64,
    completed_missions: i64,
    new_mission_score: f64,
) -> f64 {
    let clamped_new = new_mission_score.clamp(0.0, 100.0);
    if completed_missions <= 0 {
        return clamped_new;
    }
    // Weight recent evaluations meaningfully while keeping historical stability (cap history at 9)
    let weight = (completed_missions.min(9)) as f64;
    ((current_score * weight + clamped_new) / (weight + 1.0)).clamp(0.0, 100.0)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Competency {
    pub id: i64,
    pub slug: String,
    pub name: String,
    pub domain: String,
    pub description: Option<String>,
    pub default_sensitivity_level: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertCompetencyRequest {
    pub slug: String,
    pub name: String,
    pub domain: Option<String>,
    pub description: Option<String>,
    pub default_sensitivity_level: Option<String>,
}

impl UpsertCompetencyRequest {
    pub fn validate(&self) -> Result<()> {
        if self.slug.trim().is_empty() {
            bail!("Competency slug cannot be empty");
        }
        if self.name.trim().is_empty() {
            bail!("Competency name cannot be empty");
        }
        if let Some(ref lvl) = self.default_sensitivity_level {
            validate_in(lvl, VALID_SENSITIVITY_LEVELS, "default_sensitivity_level")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RankedActorMatch {
    pub actor_id: i64,
    pub actor_name: String,
    pub actor_status: String,
    pub sensitivity_level: String,
    pub competency_slug: String,
    pub proficiency_score: f64,
    pub missions_count: i64,
    pub success_count: i64,
    pub last_evaluated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvaluateCompetencyRequest {
    pub score: f64,
    pub succeeded: bool,
}

impl EvaluateCompetencyRequest {
    pub fn validate(&self) -> Result<()> {
        if !self.score.is_finite() || !(0.0..=100.0).contains(&self.score) {
            bail!("score must be between 0.0 and 100.0");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VersionedSkill {
    pub id: i64,
    pub slug: String,
    pub version: String,
    pub kind: String,
    pub name: String,
    pub description: Option<String>,
    pub source_uri: Option<String>,
    pub checksum: Option<String>,
    pub required_sensitivity_max: String,
    pub config_template: Value,
    pub status: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertSkillRequest {
    pub slug: String,
    pub version: String,
    pub kind: String,
    pub name: String,
    pub description: Option<String>,
    pub source_uri: Option<String>,
    pub checksum: Option<String>,
    pub required_sensitivity_max: Option<String>,
    pub config_template: Option<Value>,
    pub status: Option<String>,
}

impl UpsertSkillRequest {
    pub fn validate(&self) -> Result<()> {
        if self.slug.trim().is_empty() {
            bail!("Skill slug cannot be empty");
        }
        if self.version.trim().is_empty() {
            bail!("Skill version cannot be empty");
        }
        if self.name.trim().is_empty() {
            bail!("Skill name cannot be empty");
        }
        validate_in(&self.kind, VALID_SKILL_KINDS, "kind")?;
        if let Some(ref lvl) = self.required_sensitivity_max {
            validate_in(lvl, VALID_SENSITIVITY_LEVELS, "required_sensitivity_max")?;
        }
        if let Some(ref st) = self.status {
            validate_in(st, VALID_SKILL_STATUSES, "status")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MissionContract {
    pub id: i64,
    pub mission_id: String,
    pub actor_id: Option<i64>,
    pub competency_id: Option<i64>,
    pub title: String,
    pub sensitivity_level: String,
    pub execution_namespace: String,
    pub injected_skills: Value,
    pub allowed_mcps: Value,
    pub applied_rule_ids: Value,
    pub budget_usd: Option<f64>,
    pub status: String,
    pub evaluation_score: Option<f64>,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateMissionContractRequest {
    pub mission_id: String,
    pub actor_id: Option<i64>,
    pub competency_id: Option<i64>,
    pub title: String,
    pub sensitivity_level: Option<String>,
    pub injected_skills: Option<Value>,
    pub allowed_mcps: Option<Value>,
    pub applied_rule_ids: Option<Value>,
    pub budget_usd: Option<f64>,
    pub created_by: Option<String>,
}

impl CreateMissionContractRequest {
    pub fn validate(&self) -> Result<()> {
        if self.mission_id.trim().is_empty() {
            bail!("mission_id cannot be empty");
        }
        if self.title.trim().is_empty() {
            bail!("title cannot be empty");
        }
        if let Some(ref lvl) = self.sensitivity_level {
            validate_in(lvl, VALID_SENSITIVITY_LEVELS, "sensitivity_level")?;
        }
        if let Some(budget) = self.budget_usd {
            if !budget.is_finite() || budget < 0.0 {
                bail!("budget_usd must be non-negative");
            }
        }
        Ok(())
    }

    pub fn resolved_sensitivity(&self) -> &str {
        self.sensitivity_level.as_deref().unwrap_or("medium")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateMissionContractRequest {
    pub status: Option<String>,
    pub evaluation_score: Option<f64>,
}

impl UpdateMissionContractRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(ref st) = self.status {
            validate_in(st, VALID_CONTRACT_STATUSES, "status")?;
        }
        if let Some(score) = self.evaluation_score {
            if !score.is_finite() || !(0.0..=100.0).contains(&score) {
                bail!("evaluation_score must be between 0.0 and 100.0");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_execution_namespace() {
        assert_eq!(resolve_execution_namespace("low"), SQUAD_NS_STANDARD);
        assert_eq!(resolve_execution_namespace("medium"), SQUAD_NS_STANDARD);
        assert_eq!(resolve_execution_namespace("high"), SQUAD_NS_SENSITIVE);
        assert_eq!(resolve_execution_namespace("critical"), SQUAD_NS_SENSITIVE);
    }

    #[test]
    fn test_compute_updated_proficiency_score() {
        assert_eq!(compute_updated_proficiency_score(50.0, 0, 90.0), 90.0);
        let next = compute_updated_proficiency_score(80.0, 4, 100.0);
        assert!((next - 84.0).abs() < 1e-6);
        assert_eq!(compute_updated_proficiency_score(95.0, 10, 150.0), 95.5);
    }

    #[test]
    fn test_upsert_skill_validation() {
        let valid = UpsertSkillRequest {
            slug: "security-sast".to_string(),
            version: "1.2.0".to_string(),
            kind: "linter".to_string(),
            name: "SAST Scanner".to_string(),
            description: None,
            source_uri: None,
            checksum: None,
            required_sensitivity_max: Some("critical".to_string()),
            config_template: None,
            status: Some("active".to_string()),
        };
        assert!(valid.validate().is_ok());

        let bad_kind = UpsertSkillRequest {
            kind: "unknown".to_string(),
            ..valid
        };
        assert!(bad_kind.validate().is_err());
    }
}
