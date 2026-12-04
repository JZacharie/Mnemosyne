use crate::domain::governance::{
    BusinessRule, CapabilitySearchResult, CreateDecisionRequest, CreateRuleRequest,
    EvolutionDecision, FunctionalCapability, OperationalActor, UpsertActorRequest,
};
use crate::domain::ports::{CapabilityVectorStore, EmbeddingService, GovernanceRepository};
use anyhow::Result;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{info, warn};

pub struct GovernanceUseCase {
    repo: Arc<dyn GovernanceRepository>,
    capability_store: Arc<dyn CapabilityVectorStore>,
    embedding_service: Arc<dyn EmbeddingService>,
}

impl GovernanceUseCase {
    pub fn new(
        repo: Arc<dyn GovernanceRepository>,
        capability_store: Arc<dyn CapabilityVectorStore>,
        embedding_service: Arc<dyn EmbeddingService>,
    ) -> Self {
        Self {
            repo,
            capability_store,
            embedding_service,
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

    pub async fn create_rule(&self, req: CreateRuleRequest) -> Result<BusinessRule> {
        self.repo.create_rule(req).await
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

        self.capability_store
            .search_capabilities(vector, limit.max(1))
            .await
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
            async fn create_rule(&self, req: CreateRuleRequest) -> Result<BusinessRule>;
            async fn list_capabilities(&self, actor_id: Option<i64>) -> Result<Vec<FunctionalCapability>>;
            async fn create_decision(&self, req: CreateDecisionRequest) -> Result<EvolutionDecision>;
            async fn list_decisions(&self, actor_id: Option<i64>, wave: Option<String>) -> Result<Vec<EvolutionDecision>>;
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
    async fn test_search_capabilities_returns_matches() {
        let repo = MockGovernanceRepoImpl::new();
        let mut store = MockCapabilityStoreImpl::new();
        let mut embedder = MockEmbeddingSvcImpl::new();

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
            }])
        });

        let uc = GovernanceUseCase::new(Arc::new(repo), Arc::new(store), Arc::new(embedder));
        let results = uc.search_capabilities("reconnaissance", 5).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].capability_name, "tactical_recon");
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
}
