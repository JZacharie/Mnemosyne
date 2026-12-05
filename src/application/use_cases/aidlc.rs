use crate::domain::aidlc::{
    AidlcAuditEntry, AidlcMarkdownExport, AidlcUnit, AidlcWorkflow, AuditFilter,
    CreateAuditEntryRequest, CreateUnitRequest, CreateWorkflowRequest, UpdateUnitRequest,
    UpdateWorkflowRequest, VALID_AIDLC_PHASES,
};
use crate::domain::ports::AidlcRepository;
use anyhow::Result;
use serde_json::Value;
use std::fmt::Write as _;
use std::sync::Arc;

pub struct AidlcUseCase {
    repo: Arc<dyn AidlcRepository>,
}

impl AidlcUseCase {
    pub fn new(repo: Arc<dyn AidlcRepository>) -> Self {
        Self { repo }
    }

    pub async fn create_workflow(&self, req: CreateWorkflowRequest) -> Result<AidlcWorkflow> {
        req.validate()?;
        self.repo.create_workflow(req).await
    }

    pub async fn list_workflows(
        &self,
        status: Option<String>,
        current_phase: Option<String>,
        target_repo: Option<String>,
    ) -> Result<Vec<AidlcWorkflow>> {
        self.repo
            .list_workflows(status, current_phase, target_repo)
            .await
    }

    pub async fn get_workflow(&self, id: i64) -> Result<Option<AidlcWorkflow>> {
        self.repo.get_workflow(id).await
    }

    pub async fn update_workflow(
        &self,
        id: i64,
        req: UpdateWorkflowRequest,
    ) -> Result<Option<AidlcWorkflow>> {
        req.validate()?;
        self.repo.update_workflow(id, req).await
    }

    pub async fn create_unit(
        &self,
        workflow_id: i64,
        req: CreateUnitRequest,
    ) -> Result<Option<AidlcUnit>> {
        req.validate()?;
        self.repo.create_unit(workflow_id, req).await
    }

    pub async fn list_units(
        &self,
        workflow_id: i64,
        status: Option<String>,
    ) -> Result<Vec<AidlcUnit>> {
        self.repo.list_units(workflow_id, status).await
    }

    pub async fn get_unit(&self, workflow_id: i64, unit_id: i64) -> Result<Option<AidlcUnit>> {
        self.repo.get_unit(workflow_id, unit_id).await
    }

    pub async fn update_unit(
        &self,
        workflow_id: i64,
        unit_id: i64,
        req: UpdateUnitRequest,
    ) -> Result<Option<AidlcUnit>> {
        req.validate()?;
        self.repo.update_unit(workflow_id, unit_id, req).await
    }

    pub async fn append_audit_entry(
        &self,
        req: CreateAuditEntryRequest,
    ) -> Result<AidlcAuditEntry> {
        req.validate()?;
        self.repo.append_audit_entry(req).await
    }

    pub async fn list_audit_entries(&self, filter: AuditFilter) -> Result<Vec<AidlcAuditEntry>> {
        self.repo.list_audit_entries(filter).await
    }

    pub async fn export_markdown(&self, workflow_id: i64) -> Result<Option<AidlcMarkdownExport>> {
        let Some(workflow) = self.repo.get_workflow(workflow_id).await? else {
            return Ok(None);
        };

        let units = self.repo.list_units(workflow_id, None).await?;
        let audit_entries = self
            .repo
            .list_audit_entries(AuditFilter {
                workflow_id: Some(workflow_id),
                limit: Some(10_000),
                ..Default::default()
            })
            .await?;

        let aidlc_state_md = render_aidlc_state_md(&workflow, &units);
        let audit_md = render_audit_md(&workflow, &audit_entries);

        Ok(Some(AidlcMarkdownExport {
            workflow_id,
            aidlc_state_md,
            audit_md,
        }))
    }
}

pub fn render_aidlc_state_md(workflow: &AidlcWorkflow, units: &[AidlcUnit]) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# AI-DLC State: {}", workflow.name);
    let _ = writeln!(out);
    let _ = writeln!(out, "- **Workflow ID**: `{}`", workflow.id);
    let _ = writeln!(out, "- **Status**: `{}`", workflow.status);
    let _ = writeln!(out, "- **Current Phase**: `{}`", workflow.current_phase);
    let _ = writeln!(
        out,
        "- **Target Repo**: `{}`",
        workflow.target_repo.as_deref().unwrap_or("unspecified")
    );
    if let Some(ref created_by) = workflow.created_by {
        let _ = writeln!(out, "- **Created By**: `{}`", created_by);
    }
    let _ = writeln!(
        out,
        "- **Created At**: `{}`",
        workflow.created_at.to_rfc3339()
    );
    let _ = writeln!(
        out,
        "- **Updated At**: `{}`",
        workflow.updated_at.to_rfc3339()
    );
    if let Some(ref desc) = workflow.description {
        let _ = writeln!(out);
        let _ = writeln!(out, "## Description");
        let _ = writeln!(out);
        let _ = writeln!(out, "{}", desc);
    }

    let _ = writeln!(out);
    let _ = writeln!(out, "## Phase Progression");
    let _ = writeln!(out);

    let current_idx = VALID_AIDLC_PHASES
        .iter()
        .position(|p| *p == workflow.current_phase)
        .unwrap_or(0);
    let is_completed = workflow.status == "completed";

    for (idx, phase) in VALID_AIDLC_PHASES.iter().enumerate() {
        let marker = if is_completed || idx < current_idx {
            "x"
        } else if idx == current_idx {
            ">"
        } else {
            " "
        };
        let _ = writeln!(out, "- [{}] `{}`", marker, phase);
    }

    let _ = writeln!(out);
    let _ = writeln!(out, "## Shared Context");
    let _ = writeln!(out);
    let _ = writeln!(out, "```json");
    let _ = writeln!(
        out,
        "{}",
        serde_json::to_string_pretty(&workflow.shared_context).unwrap_or_else(|_| "{}".to_string())
    );
    let _ = writeln!(out, "```");

    let _ = writeln!(out);
    let _ = writeln!(out, "## Units of Work ({})", units.len());
    let _ = writeln!(out);

    if units.is_empty() {
        let _ = writeln!(out, "_No units registered yet._");
    } else {
        for unit in units {
            let check = if unit.status == "completed" { "x" } else { " " };
            let _ = writeln!(
                out,
                "### [{}] #{} {} (`{}` | `{}`)",
                check, unit.id, unit.name, unit.unit_type, unit.status
            );
            if let Some(ref actor) = unit.assigned_actor {
                let _ = writeln!(out, "- **Assigned Actor**: `{}`", actor);
            }
            if let Some(ref desc) = unit.description {
                let _ = writeln!(out, "- **Description**: {}", desc);
            }

            if let Some(criteria) = unit.acceptance_criteria.as_array() {
                if !criteria.is_empty() {
                    let _ = writeln!(out, "- **Acceptance Criteria**:");
                    for item in criteria {
                        match item {
                            Value::String(s) => {
                                let _ = writeln!(out, "  - [{}] {}", check, s);
                            }
                            other => {
                                let _ = writeln!(out, "  - [{}] {}", check, other);
                            }
                        }
                    }
                }
            }

            if let Some(artifacts) = unit.artifacts.as_array() {
                if !artifacts.is_empty() {
                    let _ = writeln!(out, "- **Artifacts**:");
                    for art in artifacts {
                        match art {
                            Value::String(s) => {
                                let _ = writeln!(out, "  - `{}`", s);
                            }
                            other => {
                                let _ = writeln!(out, "  - `{}`", other);
                            }
                        }
                    }
                }
            }
            let _ = writeln!(out);
        }
    }

    out
}

pub fn render_audit_md(workflow: &AidlcWorkflow, entries: &[AidlcAuditEntry]) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# AI-DLC Audit Trail: {}", workflow.name);
    let _ = writeln!(out);
    let _ = writeln!(out, "- **Workflow ID**: `{}`", workflow.id);
    let _ = writeln!(
        out,
        "- **Target Repo**: `{}`",
        workflow.target_repo.as_deref().unwrap_or("unspecified")
    );
    let _ = writeln!(out, "- **Total Entries**: `{}`", entries.len());
    let _ = writeln!(
        out,
        "- **Immutability**: `append-only (PostgreSQL trigger enforced)`"
    );
    let _ = writeln!(out);

    if entries.is_empty() {
        let _ = writeln!(out, "_No audit entries recorded yet._");
        return out;
    }

    let _ = writeln!(
        out,
        "| ID | Timestamp (UTC) | Phase | Event Type | Actor | Unit ID | Decision | Approved By | Prompt Hash | Trace ID |"
    );
    let _ = writeln!(out, "|---:|---|---|---|---|---:|---|---|---|---|");

    for entry in entries {
        let unit_id = entry
            .unit_id
            .map(|id| id.to_string())
            .unwrap_or_else(|| "-".to_string());
        let decision = escape_md_cell(entry.decision.as_deref().unwrap_or("-"));
        let approved_by = escape_md_cell(entry.approved_by.as_deref().unwrap_or("-"));
        let prompt_hash = escape_md_cell(entry.prompt_hash.as_deref().unwrap_or("-"));
        let trace_id = escape_md_cell(entry.trace_id.as_deref().unwrap_or("-"));
        let actor_name = escape_md_cell(&entry.actor_name);
        let event_type = escape_md_cell(&entry.event_type);

        let _ = writeln!(
            out,
            "| {} | {} | `{}` | `{}` | `{}` | {} | {} | {} | `{}` | `{}` |",
            entry.id,
            entry.created_at.to_rfc3339(),
            entry.phase,
            event_type,
            actor_name,
            unit_id,
            decision,
            approved_by,
            prompt_hash,
            trace_id
        );
    }

    out
}

fn escape_md_cell(input: &str) -> String {
    input.replace('|', "\\|").replace('\n', " ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use chrono::{TimeZone, Utc};
    use mockall::mock;
    use serde_json::json;

    mock! {
        pub AidlcRepoImpl {}
        #[async_trait]
        impl AidlcRepository for AidlcRepoImpl {
            async fn create_workflow(&self, req: CreateWorkflowRequest) -> Result<AidlcWorkflow>;
            async fn list_workflows(
                &self,
                status: Option<String>,
                current_phase: Option<String>,
                target_repo: Option<String>,
            ) -> Result<Vec<AidlcWorkflow>>;
            async fn get_workflow(&self, id: i64) -> Result<Option<AidlcWorkflow>>;
            async fn update_workflow(
                &self,
                id: i64,
                req: UpdateWorkflowRequest,
            ) -> Result<Option<AidlcWorkflow>>;
            async fn create_unit(
                &self,
                workflow_id: i64,
                req: CreateUnitRequest,
            ) -> Result<Option<AidlcUnit>>;
            async fn list_units(
                &self,
                workflow_id: i64,
                status: Option<String>,
            ) -> Result<Vec<AidlcUnit>>;
            async fn get_unit(&self, workflow_id: i64, unit_id: i64) -> Result<Option<AidlcUnit>>;
            async fn update_unit(
                &self,
                workflow_id: i64,
                unit_id: i64,
                req: UpdateUnitRequest,
            ) -> Result<Option<AidlcUnit>>;
            async fn append_audit_entry(&self, req: CreateAuditEntryRequest) -> Result<AidlcAuditEntry>;
            async fn list_audit_entries(&self, filter: AuditFilter) -> Result<Vec<AidlcAuditEntry>>;
        }
    }

    fn sample_workflow() -> AidlcWorkflow {
        let ts = Utc.with_ymd_and_hms(2026, 12, 5, 6, 0, 0).unwrap();
        AidlcWorkflow {
            id: 42,
            name: "aidlc-mnemosyne-68".to_string(),
            description: Some("Persist AI-DLC lifecycle in Postgres".to_string()),
            current_phase: "construction".to_string(),
            status: "active".to_string(),
            shared_context: json!({"issue": 68, "branch": "feat/issue-68-aidlc-persistence"}),
            target_repo: Some("JZacharie/Mnemosyne".to_string()),
            created_by: Some("kusanagi".to_string()),
            created_at: ts,
            updated_at: ts,
        }
    }

    fn sample_unit() -> AidlcUnit {
        let ts = Utc.with_ymd_and_hms(2026, 12, 5, 6, 5, 0).unwrap();
        AidlcUnit {
            id: 7,
            workflow_id: 42,
            name: "migration-005".to_string(),
            description: Some("Create aidlc_workflows, aidlc_units, aidlc_audit_trail".to_string()),
            unit_type: "bolt".to_string(),
            status: "completed".to_string(),
            acceptance_criteria: json!([
                "Migration applies cleanly",
                "Trigger blocks UPDATE/DELETE"
            ]),
            artifacts: json!(["migrations/005_aidlc_lifecycle.sql"]),
            assigned_actor: Some("batou".to_string()),
            created_at: ts,
            updated_at: ts,
        }
    }

    fn sample_audit() -> AidlcAuditEntry {
        let ts = Utc.with_ymd_and_hms(2026, 12, 5, 6, 10, 0).unwrap();
        AidlcAuditEntry {
            id: 101,
            workflow_id: 42,
            unit_id: Some(7),
            actor_name: "kusanagi".to_string(),
            phase: "construction".to_string(),
            event_type: "human_approval".to_string(),
            prompt_hash: Some("sha256:deadbeef".to_string()),
            decision: Some("approved".to_string()),
            approved_by: Some("joseph".to_string()),
            trace_id: Some("trace-68".to_string()),
            metadata: json!({"pr": 69}),
            created_at: ts,
        }
    }

    #[tokio::test]
    async fn test_export_markdown_returns_none_when_workflow_missing() {
        let mut repo = MockAidlcRepoImpl::new();
        repo.expect_get_workflow()
            .with(mockall::predicate::eq(999))
            .returning(|_| Ok(None));

        let uc = AidlcUseCase::new(Arc::new(repo));
        let export = uc.export_markdown(999).await.unwrap();
        assert!(export.is_none());
    }

    #[tokio::test]
    async fn test_export_markdown_renders_state_and_audit() {
        let mut repo = MockAidlcRepoImpl::new();
        let wf = sample_workflow();
        let unit = sample_unit();
        let audit = sample_audit();

        repo.expect_get_workflow()
            .with(mockall::predicate::eq(42))
            .returning(move |_| Ok(Some(wf.clone())));
        repo.expect_list_units()
            .with(mockall::predicate::eq(42), mockall::predicate::eq(None))
            .returning(move |_, _| Ok(vec![unit.clone()]));
        repo.expect_list_audit_entries().returning(move |filter| {
            assert_eq!(filter.workflow_id, Some(42));
            Ok(vec![audit.clone()])
        });

        let uc = AidlcUseCase::new(Arc::new(repo));
        let export = uc
            .export_markdown(42)
            .await
            .unwrap()
            .expect("export should exist");

        assert_eq!(export.workflow_id, 42);
        assert!(export
            .aidlc_state_md
            .contains("# AI-DLC State: aidlc-mnemosyne-68"));
        assert!(export.aidlc_state_md.contains("- [x] `initialization`"));
        assert!(export.aidlc_state_md.contains("- [x] `ideation`"));
        assert!(export.aidlc_state_md.contains("- [x] `inception`"));
        assert!(export.aidlc_state_md.contains("- [>] `construction`"));
        assert!(export.aidlc_state_md.contains("- [ ] `operations`"));
        assert!(export
            .aidlc_state_md
            .contains("### [x] #7 migration-005 (`bolt` | `completed`)"));
        assert!(export
            .aidlc_state_md
            .contains("migrations/005_aidlc_lifecycle.sql"));

        assert!(export
            .audit_md
            .contains("# AI-DLC Audit Trail: aidlc-mnemosyne-68"));
        assert!(export.audit_md.contains("`human_approval`"));
        assert!(export.audit_md.contains("`sha256:deadbeef`"));
        assert!(export.audit_md.contains("joseph"));
        assert!(export.audit_md.contains("`trace-68`"));
    }

    #[tokio::test]
    async fn test_create_workflow_rejects_invalid_phase() {
        let repo = MockAidlcRepoImpl::new();
        let uc = AidlcUseCase::new(Arc::new(repo));

        let res = uc
            .create_workflow(CreateWorkflowRequest {
                name: "invalid-wf".to_string(),
                description: None,
                current_phase: Some("bogus".to_string()),
                status: None,
                shared_context: None,
                target_repo: None,
                created_by: None,
            })
            .await;

        assert!(res.is_err());
    }
}
