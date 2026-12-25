use crate::domain::acl::{AclContext, MemoryTier};
use crate::domain::aidlc::{
    AidlcAuditEntry, AidlcUnit, AidlcWorkflow, AuditFilter, CreateAuditEntryRequest,
    CreateUnitRequest, CreateWorkflowRequest, UpdateUnitRequest, UpdateWorkflowRequest,
};
use crate::domain::codebase::{CodebaseChunk, CodebaseSearchResult};
use crate::domain::entities::{
    AuditLog, Document, DocumentChunk, PipelineRun, PipelineRunSummary, User,
};
use crate::domain::governance::{
    BusinessRule, CapabilitySearchResult, CreateDecisionRequest, CreateRuleRequest,
    DecisionTransitionError, EvolutionDecision, FunctionalCapability, OperationalActor,
    UpdateRuleRequest, UpsertActorRequest,
};
use anyhow::Result;
use async_trait::async_trait;
use serde_json::Value;
use uuid::Uuid;

#[async_trait]
pub trait VectorStore: Send + Sync {
    async fn save_chunks(&self, chunks: Vec<DocumentChunk>, collection_name: &str) -> Result<()>;
    async fn search(
        &self,
        query_text: &str,
        query_vector: Vec<f32>,
        limit: usize,
        collection_name: &str,
        acl: &AclContext,
    ) -> Result<Vec<DocumentChunk>>;
    async fn health_check(&self) -> Result<()>;
    async fn get_collection_info(&self, collection_name: &str) -> Result<Value>;
}

/// Append-only audit repository writing to `memory_audit_log` (migration 008).
#[async_trait]
pub trait MemoryAuditRepository: Send + Sync {
    async fn log_memory_event(
        &self,
        acl: &AclContext,
        action: &str,
        tier: MemoryTier,
        hits_returned: i32,
        latency_ms: Option<i32>,
    ) -> Result<()>;

    async fn log_acl_denied(
        &self,
        tenant_id: &str,
        mission_id: &str,
        agent_id: &str,
        tier: MemoryTier,
        reason: &str,
    ) -> Result<()>;
}

/// Knowledge graph repository enforcing ACL pushdown directly in Memgraph Cypher queries.
#[async_trait]
pub trait GraphRepository: Send + Sync {
    async fn query_context(&self, service_names: &[String], acl: &AclContext)
        -> Result<Vec<Value>>;

    async fn sync_nodes(&self, nodes: Vec<Value>, acl: &AclContext) -> Result<usize>;
}

/// Cache repository enforcing deterministic `acl_hash` key partitioning (Redis/Dragonfly).
#[async_trait]
pub trait CacheRepository: Send + Sync {
    async fn get_cached(&self, query_hash: &str, acl: &AclContext) -> Result<Option<Value>>;
    async fn set_cached(
        &self,
        query_hash: &str,
        value: &Value,
        ttl_secs: u64,
        acl: &AclContext,
    ) -> Result<()>;
}

#[async_trait]
pub trait EmbeddingService: Send + Sync {
    async fn generate_embeddings(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>>;
}

#[async_trait]
pub trait RerankingService: Send + Sync {
    async fn rerank(
        &self,
        query: &str,
        documents: Vec<DocumentChunk>,
        top_n: usize,
    ) -> Result<Vec<DocumentChunk>>;
}

#[async_trait]
pub trait FileScanner: Send + Sync {
    async fn scan_directory(&self, path: &str) -> Result<Vec<String>>;
    async fn load_document(&self, file_path: &str) -> Result<Document>;
}

#[async_trait]
pub trait UserRepository: Send + Sync {
    async fn get_by_username(&self, username: &str) -> Result<Option<User>>;
    #[allow(dead_code)]
    async fn create(&self, user: User) -> Result<User>;
}

#[async_trait]
pub trait AuditRepository: Send + Sync {
    async fn log(&self, entry: AuditLog) -> Result<()>;
    #[allow(dead_code)]
    async fn get_by_user(&self, user_id: Uuid) -> Result<Vec<AuditLog>>;
}

#[async_trait]
pub trait PipelineRepository: Send + Sync {
    async fn create_run(&self, run: PipelineRun) -> Result<()>;
    async fn update_run(&self, run: PipelineRun) -> Result<()>;
    async fn get_run(&self, id: Uuid) -> Result<Option<PipelineRun>>;
    async fn get_run_by_file_path(&self, file_path: &str) -> Result<Option<PipelineRun>>;
    async fn get_run_summary_by_file_path(
        &self,
        file_path: &str,
    ) -> Result<Option<PipelineRunSummary>>;
    async fn list_runs(&self) -> Result<Vec<PipelineRun>>;
    async fn get_indexing_stats(&self) -> Result<Value>;
    async fn log_search(
        &self,
        id: Uuid,
        query: &str,
        results_count: i32,
        duration_ms: i32,
    ) -> Result<()>;
    async fn get_usage_stats(&self) -> Result<Value>;
}

#[async_trait]
pub trait LLMService: Send + Sync {
    async fn generate_text(&self, system_prompt: &str, user_prompt: &str) -> Result<String>;
}

#[async_trait]
pub trait GovernanceRepository: Send + Sync {
    async fn upsert_actor(&self, req: UpsertActorRequest) -> Result<OperationalActor>;
    async fn list_actors(
        &self,
        status: Option<String>,
        actor_type: Option<String>,
    ) -> Result<Vec<OperationalActor>>;
    async fn get_actor(&self, id: i64) -> Result<Option<OperationalActor>>;
    async fn get_actor_by_name(&self, name: &str) -> Result<Option<OperationalActor>>;
    async fn create_rule(&self, req: CreateRuleRequest) -> Result<BusinessRule>;
    async fn list_rules(
        &self,
        status: Option<String>,
        rule_type: Option<String>,
    ) -> Result<Vec<BusinessRule>>;
    async fn update_rule(&self, id: i64, req: UpdateRuleRequest) -> Result<Option<BusinessRule>>;
    async fn list_capabilities(&self, actor_id: Option<i64>) -> Result<Vec<FunctionalCapability>>;
    async fn create_decision(&self, req: CreateDecisionRequest) -> Result<EvolutionDecision>;
    async fn list_decisions(
        &self,
        actor_id: Option<i64>,
        wave: Option<String>,
    ) -> Result<Vec<EvolutionDecision>>;
    async fn get_decision(&self, id: i64) -> Result<Option<EvolutionDecision>>;
    async fn transition_decision_status(
        &self,
        id: i64,
        target_status: &str,
        decided_by: &str,
        reason: Option<String>,
    ) -> Result<std::result::Result<EvolutionDecision, DecisionTransitionError>>;
}

#[async_trait]
pub trait CapabilityVectorStore: Send + Sync {
    async fn upsert_capability(
        &self,
        actor: &OperationalActor,
        capability: &FunctionalCapability,
        vector: Vec<f32>,
    ) -> Result<()>;
    async fn search_capabilities(
        &self,
        query_vector: Vec<f32>,
        limit: usize,
    ) -> Result<Vec<CapabilitySearchResult>>;
}

#[async_trait]
pub trait AidlcRepository: Send + Sync {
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
    async fn list_units(&self, workflow_id: i64, status: Option<String>) -> Result<Vec<AidlcUnit>>;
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

#[async_trait]
pub trait CodebaseVectorStore: Send + Sync {
    async fn upsert_codebase_chunks(&self, chunks: Vec<CodebaseChunk>) -> Result<()>;
    async fn search_codebase(
        &self,
        query_vector: Vec<f32>,
        repo: Option<String>,
        artifact_type: Option<String>,
        limit: usize,
    ) -> Result<Vec<CodebaseSearchResult>>;
}
