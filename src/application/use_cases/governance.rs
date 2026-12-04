use crate::domain::governance::{
    BusinessRule, CapabilitySearchResult, CreateDecisionRequest, CreateRuleRequest,
    DecisionReviewRequest, DecisionTransitionError, EvolutionDecision, FunctionalCapability,
    OperationalActor, PolicyEvaluation, UpdateRuleRequest, UpsertActorRequest,
};
use crate::domain::ports::{CapabilityVectorStore, EmbeddingService, GovernanceRepository};
use anyhow::Result;
use chrono::Utc;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{info, warn};

pub struct PolicyEvaluationUseCase {
    repo: Arc<dyn GovernanceRepository>,
}

impl PolicyEvaluationUseCase {
    pub fn new(repo: Arc<dyn GovernanceRepository>) -> Self {
        Self { repo }
    }

    pub async fn evaluate_capabilities(
        &self,
        mut results: Vec<CapabilitySearchResult>,
    ) -> Result<Vec<CapabilitySearchResult>> {
        if results.is_empty() {
            return Ok(results);
        }

        let now = Utc::now();
        let active_rules: Vec<BusinessRule> = self
            .repo
            .list_rules(Some("active".to_string()), None)
            .await?
            .into_iter()
            .filter(|r| r.expires_at.map(|exp| exp > now).unwrap_or(true))
            .collect();

        let actors = self.repo.list_actors(None, None).await?;
        let actor_by_id: HashMap<i64, OperationalActor> =
            actors.iter().map(|a| (a.id, a.clone())).collect();
        let actor_by_name: HashMap<String, OperationalActor> =
            actors.into_iter().map(|a| (a.name.clone(), a)).collect();

        for result in &mut results {
            let actor = actor_by_id
                .get(&result.actor_id)
                .or_else(|| actor_by_name.get(&result.actor_name));
            let eval = evaluate_policy_for_capability(result, actor, &active_rules);
            result.sensitivity_level = eval.sensitivity_level;
            result.allowed = eval.allowed;
            result.requires_human_gate = eval.requires_human_gate;
            result.reason = eval.reason;
        }

        Ok(results)
    }
}

fn sensitivity_rank(level: &str) -> u8 {
    match level.to_ascii_lowercase().as_str() {
        "low" => 0,
        "medium" => 1,
        "high" => 2,
        "critical" => 3,
        _ => 1,
    }
}

fn matches_str_or_array(cond: &Value, keys: &[&str], actual: &str) -> bool {
    let Some(map) = cond.as_object() else {
        return true;
    };
    let Some(val) = keys.iter().find_map(|k| map.get(*k)) else {
        return true;
    };
    match val {
        Value::String(s) => s.eq_ignore_ascii_case(actual),
        Value::Array(arr) => arr.iter().any(|item| {
            item.as_str()
                .is_some_and(|s| s.eq_ignore_ascii_case(actual))
        }),
        _ => false,
    }
}

fn rule_matches(
    rule: &BusinessRule,
    result: &CapabilitySearchResult,
    actor: &OperationalActor,
) -> bool {
    let cond = &rule.conditions;
    if let Some(expected_actor_id) = cond.get("actor_id").and_then(|v| v.as_i64()) {
        if expected_actor_id != result.actor_id {
            return false;
        }
    }
    if !matches_str_or_array(cond, &["actor_name"], &result.actor_name) {
        return false;
    }
    if !matches_str_or_array(cond, &["actor_type"], &actor.actor_type) {
        return false;
    }
    if !matches_str_or_array(
        cond,
        &["capability_name", "capability"],
        &result.capability_name,
    ) {
        return false;
    }
    if !matches_str_or_array(
        cond,
        &["sensitivity_level", "sensitivity_levels"],
        &actor.sensitivity_level,
    ) {
        return false;
    }
    if let Some(min_lvl) = cond.get("min_sensitivity_level").and_then(|v| v.as_str()) {
        if sensitivity_rank(&actor.sensitivity_level) < sensitivity_rank(min_lvl) {
            return false;
        }
    }
    true
}

pub fn evaluate_policy_for_capability(
    result: &CapabilitySearchResult,
    actor: Option<&OperationalActor>,
    active_rules: &[BusinessRule],
) -> PolicyEvaluation {
    let Some(actor) = actor else {
        return PolicyEvaluation {
            sensitivity_level: "high".to_string(),
            allowed: false,
            requires_human_gate: true,
            reason: Some(format!(
                "Actor '{}' not found in governance registry",
                result.actor_name
            )),
        };
    };

    if actor.status == "inactive" {
        return PolicyEvaluation {
            sensitivity_level: actor.sensitivity_level.clone(),
            allowed: false,
            requires_human_gate: false,
            reason: Some(format!("Actor '{}' is inactive", actor.name)),
        };
    }

    let mut allowed = true;
    let mut requires_human_gate = matches!(actor.sensitivity_level.as_str(), "high" | "critical");
    let mut reasons: Vec<String> = Vec::new();

    if requires_human_gate {
        reasons.push(format!(
            "Actor '{}' sensitivity_level '{}' requires human gate",
            actor.name, actor.sensitivity_level
        ));
    }

    for rule in active_rules {
        if !rule_matches(rule, result, actor) {
            continue;
        }

        let effect = rule
            .conditions
            .get("effect")
            .or_else(|| rule.conditions.get("action"))
            .and_then(|v| v.as_str())
            .unwrap_or(rule.rule_type.as_str())
            .to_ascii_lowercase();

        let custom_reason = rule
            .conditions
            .get("reason")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .or_else(|| rule.description.clone());

        match effect.as_str() {
            "deny" | "block" | "forbid" | "capability_deny" => {
                allowed = false;
                reasons.push(
                    custom_reason
                        .unwrap_or_else(|| format!("Denied by business rule '{}'", rule.name)),
                );
            }
            "require_human_gate" | "hitl" | "hitl_gate" | "approval_required" | "human_gate" => {
                requires_human_gate = true;
                reasons.push(custom_reason.unwrap_or_else(|| {
                    format!("Human gate required by business rule '{}'", rule.name)
                }));
            }
            "allow"
                if rule
                    .conditions
                    .get("bypass_human_gate")
                    .and_then(|v| v.as_bool())
                    == Some(true) =>
            {
                requires_human_gate = false;
            }
            _ => {}
        }
    }

    let reason = if reasons.is_empty() {
        None
    } else {
        Some(reasons.join("; "))
    };

    PolicyEvaluation {
        sensitivity_level: actor.sensitivity_level.clone(),
        allowed,
        requires_human_gate,
        reason,
    }
}

pub struct GovernanceUseCase {
    repo: Arc<dyn GovernanceRepository>,
    capability_store: Arc<dyn CapabilityVectorStore>,
    embedding_service: Arc<dyn EmbeddingService>,
    policy_eval: PolicyEvaluationUseCase,
}

impl GovernanceUseCase {
    pub fn new(
        repo: Arc<dyn GovernanceRepository>,
        capability_store: Arc<dyn CapabilityVectorStore>,
        embedding_service: Arc<dyn EmbeddingService>,
    ) -> Self {
        let policy_eval = PolicyEvaluationUseCase::new(repo.clone());
        Self {
            repo,
            capability_store,
            embedding_service,
            policy_eval,
        }
    }

    pub async fn upsert_actor(&self, req: UpsertActorRequest) -> Result<OperationalActor> {
        let actor = self.repo.upsert_actor(req).await?;
        let caps = self.repo.list_capabilities(Some(actor.id)).await?;
        if !caps.is_empty() {
            if let Err(e) = self.sync_actor_capabilities(&actor, &caps).await {
                warn!(
                    "Failed to sync capabilities to Qdrant for actor '{}' (id={}): {}",
                    actor.name, actor.id, e
                );
            }
        }
        Ok(actor)
    }

    pub async fn list_actors(
        &self,
        status: Option<String>,
        actor_type: Option<String>,
    ) -> Result<Vec<OperationalActor>> {
        self.repo.list_actors(status, actor_type).await
    }

    pub async fn get_actor(&self, id: i64) -> Result<Option<OperationalActor>> {
        self.repo.get_actor(id).await
    }

    pub async fn get_actor_by_name(&self, name: &str) -> Result<Option<OperationalActor>> {
        self.repo.get_actor_by_name(name).await
    }

    pub async fn create_rule(&self, req: CreateRuleRequest) -> Result<BusinessRule> {
        self.repo.create_rule(req).await
    }

    pub async fn list_rules(
        &self,
        status: Option<String>,
        rule_type: Option<String>,
    ) -> Result<Vec<BusinessRule>> {
        self.repo.list_rules(status, rule_type).await
    }

    pub async fn update_rule(
        &self,
        id: i64,
        req: UpdateRuleRequest,
    ) -> Result<Option<BusinessRule>> {
        self.repo.update_rule(id, req).await
    }

    pub async fn list_capabilities(
        &self,
        actor_id: Option<i64>,
    ) -> Result<Vec<FunctionalCapability>> {
        self.repo.list_capabilities(actor_id).await
    }

    pub async fn create_decision(&self, req: CreateDecisionRequest) -> Result<EvolutionDecision> {
        self.repo.create_decision(req).await
    }

    pub async fn list_decisions(
        &self,
        actor_id: Option<i64>,
        wave: Option<String>,
    ) -> Result<Vec<EvolutionDecision>> {
        self.repo.list_decisions(actor_id, wave).await
    }

    pub async fn approve_decision(
        &self,
        id: i64,
        req: DecisionReviewRequest,
    ) -> Result<std::result::Result<EvolutionDecision, DecisionTransitionError>> {
        req.validate()?;
        self.repo
            .transition_decision_status(id, "approved", req.decided_by.trim(), req.reason)
            .await
    }

    pub async fn reject_decision(
        &self,
        id: i64,
        req: DecisionReviewRequest,
    ) -> Result<std::result::Result<EvolutionDecision, DecisionTransitionError>> {
        req.validate()?;
        self.repo
            .transition_decision_status(id, "rejected", req.decided_by.trim(), req.reason)
            .await
    }

    /// Syncs all capabilities from PostgreSQL into the Qdrant `agent_capabilities` collection.
    pub async fn sync_all_capabilities(&self) -> Result<usize> {
        let actors = self.repo.list_actors(None, None).await?;
        let actor_map: HashMap<i64, OperationalActor> =
            actors.into_iter().map(|a| (a.id, a)).collect();
        let caps = self.repo.list_capabilities(None).await?;

        let mut synced = 0usize;
        for cap in &caps {
            if let Some(actor) = actor_map.get(&cap.actor_id) {
                self.sync_single_capability(actor, cap).await?;
                synced += 1;
            }
        }
        info!("Synced {} capabilities to Qdrant", synced);
        Ok(synced)
    }

    pub async fn search_capabilities(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<CapabilitySearchResult>> {
        if query.trim().is_empty() {
            return Ok(vec![]);
        }
        let embeddings = self
            .embedding_service
            .generate_embeddings(vec![query.to_string()])
            .await?;
        let vector = embeddings
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("No embedding generated for capability query"))?;

        let results = self
            .capability_store
            .search_capabilities(vector, limit.max(1))
            .await?;

        self.policy_eval.evaluate_capabilities(results).await
    }

    async fn sync_actor_capabilities(
        &self,
        actor: &OperationalActor,
        caps: &[FunctionalCapability],
    ) -> Result<()> {
        let texts: Vec<String> = caps
            .iter()
            .map(|c| format_capability_text(actor, c))
            .collect();
        let embeddings = self.embedding_service.generate_embeddings(texts).await?;
        for (cap, vec) in caps.iter().zip(embeddings) {
            self.capability_store
                .upsert_capability(actor, cap, vec)
                .await?;
        }
        Ok(())
    }

    async fn sync_single_capability(
        &self,
        actor: &OperationalActor,
        cap: &FunctionalCapability,
    ) -> Result<()> {
        let text = format_capability_text(actor, cap);
        let embeddings = self
            .embedding_service
            .generate_embeddings(vec![text])
            .await?;
        let vec = embeddings
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("No embedding generated for capability"))?;
        self.capability_store
            .upsert_capability(actor, cap, vec)
            .await
    }
}

pub fn format_capability_text(actor: &OperationalActor, cap: &FunctionalCapability) -> String {
    match cap.description.as_deref() {
        Some(desc) if !desc.trim().is_empty() => {
            format!(
                "{} ({}): {} - {}",
                actor.name, actor.actor_type, cap.capability_name, desc
            )
        }
        _ => format!(
            "{} ({}): {}",
            actor.name, actor.actor_type, cap.capability_name
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use chrono::Utc;
    use mockall::mock;
    use serde_json::json;

    mock! {
        pub GovernanceRepoImpl {}
        #[async_trait]
        impl GovernanceRepository for GovernanceRepoImpl {
            async fn upsert_actor(&self, req: UpsertActorRequest) -> Result<OperationalActor>;
            async fn list_actors(&self, status: Option<String>, actor_type: Option<String>) -> Result<Vec<OperationalActor>>;
            async fn get_actor(&self, id: i64) -> Result<Option<OperationalActor>>;
            async fn get_actor_by_name(&self, name: &str) -> Result<Option<OperationalActor>>;
            async fn create_rule(&self, req: CreateRuleRequest) -> Result<BusinessRule>;
            async fn list_rules(&self, status: Option<String>, rule_type: Option<String>) -> Result<Vec<BusinessRule>>;
            async fn update_rule(&self, id: i64, req: UpdateRuleRequest) -> Result<Option<BusinessRule>>;
            async fn list_capabilities(&self, actor_id: Option<i64>) -> Result<Vec<FunctionalCapability>>;
            async fn create_decision(&self, req: CreateDecisionRequest) -> Result<EvolutionDecision>;
            async fn list_decisions(&self, actor_id: Option<i64>, wave: Option<String>) -> Result<Vec<EvolutionDecision>>;
            async fn get_decision(&self, id: i64) -> Result<Option<EvolutionDecision>>;
            async fn transition_decision_status(
                &self,
                id: i64,
                target_status: &str,
                decided_by: &str,
                reason: Option<String>,
            ) -> Result<std::result::Result<EvolutionDecision, DecisionTransitionError>>;
        }
    }

    mock! {
        pub CapabilityStoreImpl {}
        #[async_trait]
        impl CapabilityVectorStore for CapabilityStoreImpl {
            async fn upsert_capability(&self, actor: &OperationalActor, capability: &FunctionalCapability, vector: Vec<f32>) -> Result<()>;
            async fn search_capabilities(&self, query_vector: Vec<f32>, limit: usize) -> Result<Vec<CapabilitySearchResult>>;
        }
    }

    mock! {
        pub EmbeddingSvcImpl {}
        #[async_trait]
        impl EmbeddingService for EmbeddingSvcImpl {
            async fn generate_embeddings(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>>;
        }
    }

    fn sample_actor() -> OperationalActor {
        OperationalActor {
            id: 1,
            name: "batou".to_string(),
            actor_type: "agent".to_string(),
            url: Some("http://batou:8080".to_string()),
            status: "active".to_string(),
            version: Some("1.0.0".to_string()),
            sensitivity_level: "high".to_string(),
            capabilities: json!(["tactical_recon"]),
            registered_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    fn sample_capability() -> FunctionalCapability {
        FunctionalCapability {
            id: 10,
            actor_id: 1,
            capability_name: "tactical_recon".to_string(),
            description: Some("Perform tactical reconnaissance".to_string()),
            parameters: json!({}),
            created_at: Utc::now(),
        }
    }

    #[tokio::test]
    async fn test_upsert_actor_syncs_capabilities_to_qdrant() {
        let mut repo = MockGovernanceRepoImpl::new();
        let mut store = MockCapabilityStoreImpl::new();
        let mut embedder = MockEmbeddingSvcImpl::new();

        let actor = sample_actor();
        let cap = sample_capability();

        repo.expect_upsert_actor()
            .returning(move |_| Ok(actor.clone()));
        repo.expect_list_capabilities()
            .returning(move |_| Ok(vec![cap.clone()]));
        embedder
            .expect_generate_embeddings()
            .returning(|_| Ok(vec![vec![0.1; 384]]));
        store
            .expect_upsert_capability()
            .times(1)
            .returning(|_, _, _| Ok(()));

        let uc = GovernanceUseCase::new(Arc::new(repo), Arc::new(store), Arc::new(embedder));
        let res = uc
            .upsert_actor(UpsertActorRequest {
                name: "batou".to_string(),
                actor_type: "agent".to_string(),
                url: None,
                status: None,
                version: None,
                sensitivity_level: None,
                capabilities: Some(json!(["tactical_recon"])),
            })
            .await
            .unwrap();

        assert_eq!(res.name, "batou");
    }

    #[tokio::test]
    async fn test_search_capabilities_returns_matches_with_policy_evaluation() {
        let mut repo = MockGovernanceRepoImpl::new();
        let mut store = MockCapabilityStoreImpl::new();
        let mut embedder = MockEmbeddingSvcImpl::new();

        let actor = sample_actor();
        repo.expect_list_rules()
            .with(
                mockall::predicate::eq(Some("active".to_string())),
                mockall::predicate::eq(None),
            )
            .returning(|_, _| Ok(vec![]));
        repo.expect_list_actors()
            .returning(move |_, _| Ok(vec![actor.clone()]));

        embedder
            .expect_generate_embeddings()
            .returning(|_| Ok(vec![vec![0.25; 384]]));
        store.expect_search_capabilities().returning(|_, limit| {
            assert_eq!(limit, 5);
            Ok(vec![CapabilitySearchResult {
                actor_id: 1,
                actor_name: "batou".to_string(),
                capability_name: "tactical_recon".to_string(),
                description: Some("Perform tactical reconnaissance".to_string()),
                parameters: json!({}),
                score: 0.92,
                sensitivity_level: "medium".to_string(),
                allowed: true,
                requires_human_gate: false,
                reason: None,
            }])
        });

        let uc = GovernanceUseCase::new(Arc::new(repo), Arc::new(store), Arc::new(embedder));
        let results = uc.search_capabilities("reconnaissance", 5).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].capability_name, "tactical_recon");
        assert_eq!(results[0].sensitivity_level, "high");
        assert!(results[0].allowed);
        assert!(results[0].requires_human_gate);
        assert!(results[0]
            .reason
            .as_deref()
            .unwrap_or_default()
            .contains("high"));
    }

    #[tokio::test]
    async fn test_search_capabilities_empty_query() {
        let repo = MockGovernanceRepoImpl::new();
        let store = MockCapabilityStoreImpl::new();
        let embedder = MockEmbeddingSvcImpl::new();

        let uc = GovernanceUseCase::new(Arc::new(repo), Arc::new(store), Arc::new(embedder));
        let results = uc.search_capabilities("   ", 5).await.unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn test_format_capability_text_with_and_without_description() {
        let actor = sample_actor();
        let mut cap = sample_capability();
        assert_eq!(
            format_capability_text(&actor, &cap),
            "batou (agent): tactical_recon - Perform tactical reconnaissance"
        );
        cap.description = Some("   ".to_string());
        assert_eq!(
            format_capability_text(&actor, &cap),
            "batou (agent): tactical_recon"
        );
    }

    #[tokio::test]
    async fn test_upsert_actor_succeeds_when_qdrant_sync_fails() {
        let mut repo = MockGovernanceRepoImpl::new();
        let mut store = MockCapabilityStoreImpl::new();
        let mut embedder = MockEmbeddingSvcImpl::new();

        let actor = sample_actor();
        let cap = sample_capability();

        repo.expect_upsert_actor()
            .returning(move |_| Ok(actor.clone()));
        repo.expect_list_capabilities()
            .returning(move |_| Ok(vec![cap.clone()]));
        embedder
            .expect_generate_embeddings()
            .returning(|_| Ok(vec![vec![0.1; 384]]));
        store
            .expect_upsert_capability()
            .returning(|_, _, _| Err(anyhow::anyhow!("qdrant unreachable")));

        let uc = GovernanceUseCase::new(Arc::new(repo), Arc::new(store), Arc::new(embedder));
        let res = uc
            .upsert_actor(UpsertActorRequest {
                name: "batou".to_string(),
                actor_type: "agent".to_string(),
                url: None,
                status: None,
                version: None,
                sensitivity_level: None,
                capabilities: None,
            })
            .await
            .unwrap();
        assert_eq!(res.name, "batou");
    }

    #[tokio::test]
    async fn test_sync_all_capabilities_skips_orphans_and_counts_synced() {
        let mut repo = MockGovernanceRepoImpl::new();
        let mut store = MockCapabilityStoreImpl::new();
        let mut embedder = MockEmbeddingSvcImpl::new();

        let actor = sample_actor();
        let cap_valid = sample_capability();
        let mut cap_orphan = sample_capability();
        cap_orphan.id = 11;
        cap_orphan.actor_id = 999;

        repo.expect_list_actors()
            .returning(move |_, _| Ok(vec![actor.clone()]));
        repo.expect_list_capabilities()
            .returning(move |_| Ok(vec![cap_valid.clone(), cap_orphan.clone()]));
        embedder
            .expect_generate_embeddings()
            .times(1)
            .returning(|_| Ok(vec![vec![0.2; 384]]));
        store
            .expect_upsert_capability()
            .times(1)
            .returning(|_, _, _| Ok(()));

        let uc = GovernanceUseCase::new(Arc::new(repo), Arc::new(store), Arc::new(embedder));
        let synced = uc.sync_all_capabilities().await.unwrap();
        assert_eq!(synced, 1);
    }

    #[tokio::test]
    async fn test_create_and_list_decisions_delegates_to_repo() {
        let mut repo = MockGovernanceRepoImpl::new();
        let store = MockCapabilityStoreImpl::new();
        let embedder = MockEmbeddingSvcImpl::new();

        let decision = EvolutionDecision {
            id: 42,
            actor_id: Some(1),
            decision_type: "routing_change".to_string(),
            description: "Route sensitive tasks to local GPU".to_string(),
            rationale: Some("Non-exfiltration".to_string()),
            wave: Some("Wave 3".to_string()),
            status: "executed".to_string(),
            decided_by: Some("amaraki".to_string()),
            decided_at: Utc::now(),
        };
        let d_clone = decision.clone();
        let d_list = decision.clone();

        repo.expect_create_decision()
            .times(1)
            .returning(move |_| Ok(d_clone.clone()));
        repo.expect_list_decisions()
            .times(1)
            .returning(move |_, _| Ok(vec![d_list.clone()]));

        let uc = GovernanceUseCase::new(Arc::new(repo), Arc::new(store), Arc::new(embedder));
        let created = uc
            .create_decision(CreateDecisionRequest {
                actor_id: Some(1),
                decision_type: "routing_change".to_string(),
                description: "Route sensitive tasks to local GPU".to_string(),
                rationale: Some("Non-exfiltration".to_string()),
                wave: Some("Wave 3".to_string()),
                status: Some("executed".to_string()),
                decided_by: Some("amaraki".to_string()),
            })
            .await
            .unwrap();
        assert_eq!(created.id, 42);

        let listed = uc
            .list_decisions(Some(1), Some("Wave 3".to_string()))
            .await
            .unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].decision_type, "routing_change");
    }

    fn sample_search_result(actor_id: i64, actor_name: &str, cap: &str) -> CapabilitySearchResult {
        CapabilitySearchResult {
            actor_id,
            actor_name: actor_name.to_string(),
            capability_name: cap.to_string(),
            description: Some("Test capability".to_string()),
            parameters: json!({}),
            score: 0.9,
            sensitivity_level: "medium".to_string(),
            allowed: true,
            requires_human_gate: false,
            reason: None,
        }
    }

    fn sample_rule(
        id: i64,
        name: &str,
        rule_type: &str,
        conditions: Value,
        expires_at: Option<chrono::DateTime<Utc>>,
    ) -> BusinessRule {
        BusinessRule {
            id,
            name: name.to_string(),
            description: None,
            rule_type: rule_type.to_string(),
            conditions,
            status: "active".to_string(),
            issued_by: Some("joseph".to_string()),
            issued_at: Utc::now(),
            expires_at,
        }
    }

    #[test]
    fn test_policy_evaluation_sensitivity_levels() {
        let res = sample_search_result(1, "batou", "tactical_recon");

        let mut low_actor = sample_actor();
        low_actor.sensitivity_level = "low".to_string();
        let eval_low = evaluate_policy_for_capability(&res, Some(&low_actor), &[]);
        assert!(eval_low.allowed);
        assert!(!eval_low.requires_human_gate);
        assert_eq!(eval_low.sensitivity_level, "low");
        assert!(eval_low.reason.is_none());

        let mut crit_actor = sample_actor();
        crit_actor.sensitivity_level = "critical".to_string();
        let eval_crit = evaluate_policy_for_capability(&res, Some(&crit_actor), &[]);
        assert!(eval_crit.allowed);
        assert!(eval_crit.requires_human_gate);
        assert_eq!(eval_crit.sensitivity_level, "critical");
        assert!(eval_crit.reason.is_some());
    }

    #[test]
    fn test_policy_evaluation_inactive_and_missing_actor() {
        let res = sample_search_result(1, "ghost", "stealth");

        let eval_missing = evaluate_policy_for_capability(&res, None, &[]);
        assert!(!eval_missing.allowed);
        assert!(eval_missing.requires_human_gate);
        assert!(eval_missing.reason.unwrap().contains("not found"));

        let mut inactive = sample_actor();
        inactive.status = "inactive".to_string();
        let eval_inactive = evaluate_policy_for_capability(&res, Some(&inactive), &[]);
        assert!(!eval_inactive.allowed);
        assert!(!eval_inactive.requires_human_gate);
        assert!(eval_inactive.reason.unwrap().contains("inactive"));
    }

    #[test]
    fn test_policy_evaluation_business_rules_deny_and_hitl() {
        let res = sample_search_result(1, "batou", "deploy_prod");
        let mut actor = sample_actor();
        actor.sensitivity_level = "medium".to_string();

        let hitl_rule = sample_rule(
            1,
            "require-hitl-for-deploy",
            "require_human_gate",
            json!({
                "capability_name": "deploy_prod",
                "reason": "Production deployments require HITL approval"
            }),
            None,
        );
        let eval_hitl =
            evaluate_policy_for_capability(&res, Some(&actor), std::slice::from_ref(&hitl_rule));
        assert!(eval_hitl.allowed);
        assert!(eval_hitl.requires_human_gate);
        assert_eq!(
            eval_hitl.reason.as_deref(),
            Some("Production deployments require HITL approval")
        );

        let deny_rule = sample_rule(
            2,
            "block-batou-deploy",
            "deny",
            json!({
                "actor_name": "batou",
                "capability_name": ["deploy_prod", "nuke_db"],
                "reason": "Batou is not authorized for prod deploy"
            }),
            None,
        );
        let eval_deny = evaluate_policy_for_capability(&res, Some(&actor), &[hitl_rule, deny_rule]);
        assert!(!eval_deny.allowed);
        assert!(eval_deny.requires_human_gate);
        assert!(eval_deny
            .reason
            .unwrap()
            .contains("Batou is not authorized for prod deploy"));
    }

    #[tokio::test]
    async fn test_policy_evaluation_use_case_ignores_expired_rules() {
        let mut repo = MockGovernanceRepoImpl::new();
        let mut actor = sample_actor();
        actor.sensitivity_level = "medium".to_string();

        let expired_rule = sample_rule(
            1,
            "expired-deny",
            "deny",
            json!({ "actor_name": "batou" }),
            Some(Utc::now() - chrono::Duration::hours(1)),
        );
        let active_hitl_rule = sample_rule(
            2,
            "active-hitl",
            "hitl_gate",
            json!({ "min_sensitivity_level": "medium" }),
            Some(Utc::now() + chrono::Duration::hours(1)),
        );

        repo.expect_list_rules()
            .returning(move |_, _| Ok(vec![expired_rule.clone(), active_hitl_rule.clone()]));
        repo.expect_list_actors()
            .returning(move |_, _| Ok(vec![actor.clone()]));

        let policy_uc = PolicyEvaluationUseCase::new(Arc::new(repo));
        let evaluated = policy_uc
            .evaluate_capabilities(vec![sample_search_result(1, "batou", "tactical_recon")])
            .await
            .unwrap();

        assert_eq!(evaluated.len(), 1);
        assert!(evaluated[0].allowed);
        assert!(evaluated[0].requires_human_gate);
    }

    #[tokio::test]
    async fn test_decision_approve_and_reject_transitions() {
        let mut repo = MockGovernanceRepoImpl::new();
        let store = MockCapabilityStoreImpl::new();
        let embedder = MockEmbeddingSvcImpl::new();

        let approved_decision = EvolutionDecision {
            id: 7,
            actor_id: Some(1),
            decision_type: "upgrade_agent".to_string(),
            description: "Upgrade batou to v2".to_string(),
            rationale: Some("LGTM".to_string()),
            wave: Some("Wave 4".to_string()),
            status: "approved".to_string(),
            decided_at: Utc::now(),
            decided_by: Some("joseph".to_string()),
        };
        let approved_clone = approved_decision.clone();

        repo.expect_transition_decision_status()
            .with(
                mockall::predicate::eq(7),
                mockall::predicate::eq("approved"),
                mockall::predicate::eq("joseph"),
                mockall::predicate::eq(Some("LGTM".to_string())),
            )
            .times(1)
            .returning(move |_, _, _, _| Ok(Ok(approved_clone.clone())));

        repo.expect_transition_decision_status()
            .with(
                mockall::predicate::eq(7),
                mockall::predicate::eq("rejected"),
                mockall::predicate::eq("joseph"),
                mockall::predicate::eq(Some("Too risky".to_string())),
            )
            .times(1)
            .returning(|_, _, _, _| {
                Ok(Err(DecisionTransitionError::InvalidState(
                    "approved".to_string(),
                )))
            });

        repo.expect_transition_decision_status()
            .with(
                mockall::predicate::eq(999),
                mockall::predicate::eq("rejected"),
                mockall::predicate::eq("joseph"),
                mockall::predicate::eq(None),
            )
            .times(1)
            .returning(|_, _, _, _| Ok(Err(DecisionTransitionError::NotFound)));

        let uc = GovernanceUseCase::new(Arc::new(repo), Arc::new(store), Arc::new(embedder));

        let res = uc
            .approve_decision(
                7,
                DecisionReviewRequest {
                    decided_by: "joseph".to_string(),
                    reason: Some("LGTM".to_string()),
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(res.status, "approved");
        assert_eq!(res.decided_by.as_deref(), Some("joseph"));

        let conflict = uc
            .reject_decision(
                7,
                DecisionReviewRequest {
                    decided_by: "joseph".to_string(),
                    reason: Some("Too risky".to_string()),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            conflict.unwrap_err(),
            DecisionTransitionError::InvalidState("approved".to_string())
        );

        let not_found = uc
            .reject_decision(
                999,
                DecisionReviewRequest {
                    decided_by: "joseph".to_string(),
                    reason: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(not_found.unwrap_err(), DecisionTransitionError::NotFound);

        let invalid_req = uc
            .approve_decision(
                7,
                DecisionReviewRequest {
                    decided_by: "   ".to_string(),
                    reason: None,
                },
            )
            .await;
        assert!(invalid_req.is_err());
    }

    #[tokio::test]
    async fn test_get_actor_by_name_and_rules_crud() {
        let mut repo = MockGovernanceRepoImpl::new();
        let store = MockCapabilityStoreImpl::new();
        let embedder = MockEmbeddingSvcImpl::new();

        let actor = sample_actor();
        let rule = sample_rule(1, "no-prod", "deny", json!({}), None);
        let mut updated_rule = rule.clone();
        updated_rule.status = "inactive".to_string();

        let actor_clone = actor.clone();
        let rule_clone = rule.clone();
        let updated_clone = updated_rule.clone();

        repo.expect_get_actor_by_name()
            .with(mockall::predicate::eq("batou"))
            .returning(move |_| Ok(Some(actor_clone.clone())));
        repo.expect_list_rules()
            .returning(move |_, _| Ok(vec![rule_clone.clone()]));
        repo.expect_update_rule()
            .returning(move |_, _| Ok(Some(updated_clone.clone())));

        let uc = GovernanceUseCase::new(Arc::new(repo), Arc::new(store), Arc::new(embedder));
        let found = uc.get_actor_by_name("batou").await.unwrap().unwrap();
        assert_eq!(found.name, "batou");

        let rules = uc
            .list_rules(Some("active".to_string()), None)
            .await
            .unwrap();
        assert_eq!(rules.len(), 1);

        let patched = uc
            .update_rule(
                1,
                UpdateRuleRequest {
                    description: None,
                    rule_type: None,
                    conditions: None,
                    status: Some("inactive".to_string()),
                    issued_by: None,
                    expires_at: None,
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(patched.status, "inactive");
    }
}
