use crate::domain::acl::{infer_chunk_sensitivity, AclContext};
use crate::domain::codebase::{
    CodebaseChunk, CodebaseSearchResult, CODEBASE_CONTEXT_COLLECTION, DEFAULT_CODEBASE_VECTOR_SIZE,
};
use crate::domain::entities::{DocumentChunk, DocumentMetadata};
use crate::domain::governance::{CapabilitySearchResult, FunctionalCapability, OperationalActor};
use crate::domain::ports::{CapabilityVectorStore, CodebaseVectorStore, VectorStore};
use anyhow::Result;
use async_trait::async_trait;
use qdrant_client::qdrant::{
    Condition, CreateCollectionBuilder, Distance, FieldType, Filter, PointStruct,
    QueryPointsBuilder, UpsertPointsBuilder, Value as QdrantValue, VectorParamsBuilder,
};
use qdrant_client::Qdrant;
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::sync::Mutex;
use tracing::{debug, info};

/// Qdrant payload fields referenced by `build_qdrant_acl_filter`.
/// Each one needs a keyword payload index, otherwise Qdrant has to scan the
/// payloads of the whole collection for every ACL-filtered search.
pub const ACL_PAYLOAD_INDEX_FIELDS: [&str; 4] =
    ["sensitivity_level", "tenant_id", "folder_tags", "pvc_name"];

/// Default timeout for a single Qdrant request. The qdrant-client default of 5s
/// (with one automatic retry, so 10s before the caller saw an error) was too
/// short while the collection is being optimised: cold filtered queries can
/// take several seconds. A timeout here is only the upper bound, fast queries
/// are unaffected.
pub const DEFAULT_QDRANT_TIMEOUT_SECS: u64 = 60;

/// Parses `QDRANT_TIMEOUT_SECS`; invalid or zero values fall back to the default.
pub fn parse_qdrant_timeout_secs(raw: Option<&str>) -> u64 {
    raw.and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|secs| *secs > 0)
        .unwrap_or(DEFAULT_QDRANT_TIMEOUT_SECS)
}

/// Builds a strict engine-level Qdrant `Filter::must` enforcing ACL/RBAC upstream
/// before similarity ranking (zero post-hoc filtering).
pub fn build_qdrant_acl_filter(acl: &AclContext) -> Filter {
    let mut must_conditions: Vec<Condition> = Vec::new();

    let allowed_levels: Vec<String> = acl
        .allowed_role_levels()
        .into_iter()
        .map(|s| s.to_string())
        .collect();
    must_conditions.push(Condition::matches("sensitivity_level", allowed_levels));

    // Tenant isolation when points carry `tenant_id` (or match authorized tenant)
    must_conditions.push(Condition::matches("tenant_id", acl.tenant_id.clone()));

    if !acl.allowed_domains.is_empty() {
        must_conditions.push(Condition::matches(
            "folder_tags",
            acl.allowed_domains.clone(),
        ));
    }

    if !acl.allowed_scopes.is_empty() {
        must_conditions.push(Condition::matches("pvc_name", acl.allowed_scopes.clone()));
    }

    Filter::must(must_conditions)
}

#[cfg(test)]
mod acl_filter_tests {
    use super::*;

    #[test]
    fn test_t_p3_01_qdrant_filter_must_excludes_confidential_for_standard() {
        let acl = AclContext::from_raw_headers(
            Some("section9"),
            Some("m-1"),
            Some("standard,public"),
            Some("agent-std"),
            Some("infra"),
            Some("docs"),
        )
        .unwrap();
        let filter = build_qdrant_acl_filter(&acl);
        assert_eq!(filter.must.len(), 4);
        assert!(filter.should.is_empty());
    }
}

fn get_str(payload: &HashMap<String, QdrantValue>, key: &str) -> String {
    payload
        .get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or_default()
}

fn get_i64(payload: &HashMap<String, QdrantValue>, key: &str) -> i64 {
    payload.get(key).and_then(|v| v.as_integer()).unwrap_or(0)
}

fn get_str_list(payload: &HashMap<String, QdrantValue>, key: &str) -> Vec<String> {
    payload
        .get(key)
        .and_then(|v| v.as_list())
        .map(|list| {
            list.iter()
                .filter_map(|v| v.as_str())
                .map(|s| s.to_string())
                .collect()
        })
        .unwrap_or_default()
}

fn get_optional_str(payload: &HashMap<String, QdrantValue>, key: &str) -> Option<String> {
    payload
        .get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

fn get_optional_str_list(payload: &HashMap<String, QdrantValue>, key: &str) -> Option<Vec<String>> {
    payload.get(key).and_then(|v| v.as_list()).map(|list| {
        list.iter()
            .filter_map(|v| v.as_str())
            .map(|s| s.to_string())
            .collect()
    })
}

pub fn deterministic_chunk_point_id(source_path: &str, chunk_idx: usize) -> String {
    use sha2::{Digest, Sha256};
    let hash = Sha256::digest(format!("chunk:{}:{}", source_path, chunk_idx).as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash[..16]);
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .to_string()
}

pub struct QdrantVectorStore {
    client: Qdrant,
    acl_payload_indexes_ready: Mutex<HashSet<String>>,
}

impl QdrantVectorStore {
    pub async fn new(url: &str) -> Result<Self> {
        let timeout_secs =
            parse_qdrant_timeout_secs(std::env::var("QDRANT_TIMEOUT_SECS").ok().as_deref());
        let client = Qdrant::from_url(url)
            .timeout(Duration::from_secs(timeout_secs))
            .build()?;
        info!("Qdrant client request timeout: {}s", timeout_secs);
        Ok(Self {
            client,
            acl_payload_indexes_ready: Mutex::new(HashSet::new()),
        })
    }

    async fn ensure_collection(&self, collection_name: &str, vector_size: u64) -> Result<()> {
        if !self.client.collection_exists(collection_name).await? {
            info!("Creating Qdrant collection: {}", collection_name);
            self.client
                .create_collection(
                    CreateCollectionBuilder::new(collection_name)
                        .vectors_config(VectorParamsBuilder::new(vector_size, Distance::Cosine))
                        .shard_number(1)
                        .replication_factor(1)
                        .on_disk_payload(true),
                )
                .await?;

            // Create full-text payload index for hybrid search
            self.client
                .create_field_index(
                    qdrant_client::qdrant::CreateFieldIndexCollectionBuilder::new(
                        collection_name,
                        "content",
                        FieldType::Text,
                    ),
                )
                .await?;
        }
        self.ensure_acl_payload_indexes(collection_name).await?;
        Ok(())
    }

    /// Ensures that every payload field used by the mandatory ACL filter has a
    /// keyword index. Missing indexes make Qdrant fall back to scanning the
    /// full collection for each search (tens of seconds on large collections).
    ///
    /// Runs once per collection and process; already indexed fields are skipped.
    async fn ensure_acl_payload_indexes(&self, collection_name: &str) -> Result<()> {
        let mut ready = self.acl_payload_indexes_ready.lock().await;
        if ready.contains(collection_name) {
            return Ok(());
        }

        let collection = self.client.collection_info(collection_name).await?;
        let existing: HashSet<String> = collection
            .result
            .map(|info| info.payload_schema.into_keys().collect())
            .unwrap_or_default();

        for field in ACL_PAYLOAD_INDEX_FIELDS {
            if existing.contains(field) {
                continue;
            }
            self.client
                .create_field_index(
                    qdrant_client::qdrant::CreateFieldIndexCollectionBuilder::new(
                        collection_name,
                        field,
                        FieldType::Keyword,
                    ),
                )
                .await?;
            info!(
                "Created keyword payload index '{}' on collection '{}'",
                field, collection_name
            );
        }

        ready.insert(collection_name.to_string());
        Ok(())
    }
}

#[async_trait]
impl VectorStore for QdrantVectorStore {
    async fn save_chunks(&self, chunks: Vec<DocumentChunk>, collection_name: &str) -> Result<()> {
        if chunks.is_empty() {
            return Ok(());
        }

        let vector_size = chunks[0]
            .embedding
            .as_ref()
            .map(|v| v.len() as u64)
            .unwrap_or(1024);
        self.ensure_collection(collection_name, vector_size).await?;

        let mut points = Vec::new();
        for (chunk_idx, chunk) in chunks.into_iter().enumerate() {
            if chunk.embedding.is_some() {
                let inferred_rank = infer_chunk_sensitivity(&chunk);
                let sensitivity_level = inferred_rank.as_sql_str().to_string();
                let tenant_id = chunk
                    .metadata
                    .folder_tags
                    .iter()
                    .find_map(|t| t.strip_prefix("tenant:").map(|v| v.trim().to_string()))
                    .filter(|v| !v.is_empty())
                    .unwrap_or_else(|| "section9".to_string());
                let acl_roles: Vec<String> = match inferred_rank {
                    crate::domain::acl::SensitivityRank::Low => vec!["public".to_string()],
                    crate::domain::acl::SensitivityRank::Medium => vec!["standard".to_string()],
                    crate::domain::acl::SensitivityRank::High => vec!["sensitive".to_string()],
                    crate::domain::acl::SensitivityRank::Critical => {
                        vec!["confidential".to_string()]
                    }
                };
                let Some(embedding) = chunk.embedding else {
                    continue;
                };

                let point_id = deterministic_chunk_point_id(&chunk.metadata.source_path, chunk_idx);
                let mut payload: HashMap<String, QdrantValue> = HashMap::new();
                payload.insert("content".to_string(), chunk.content.into());
                payload.insert("source_path".to_string(), chunk.metadata.source_path.into());
                payload.insert("file_name".to_string(), chunk.metadata.file_name.into());
                payload.insert("pvc_name".to_string(), chunk.metadata.pvc_name.into());
                payload.insert(
                    "file_size".to_string(),
                    (chunk.metadata.file_size as i64).into(),
                );
                payload.insert(
                    "last_modified".to_string(),
                    chunk.metadata.last_modified.into(),
                );
                payload.insert(
                    "creation_date".to_string(),
                    chunk.metadata.creation_date.into(),
                );
                payload.insert("file_hash".to_string(), chunk.metadata.file_hash.into());
                payload.insert("folder_tags".to_string(), chunk.metadata.folder_tags.into());
                payload.insert("sensitivity_level".to_string(), sensitivity_level.into());
                payload.insert("tenant_id".to_string(), tenant_id.into());
                payload.insert("acl_roles".to_string(), acl_roles.into());

                if let Some(ref tags) = chunk.metadata.inferred_tags {
                    payload.insert("inferred_tags".to_string(), tags.clone().into());
                }
                if let Some(ref summary) = chunk.metadata.document_summary {
                    payload.insert("document_summary".to_string(), summary.clone().into());
                }
                if let Some(ref entities) = chunk.metadata.detected_entities {
                    payload.insert("detected_entities".to_string(), entities.clone().into());
                }

                points.push(PointStruct::new(point_id, embedding, payload));
            }
        }

        if !points.is_empty() {
            self.client
                .upsert_points(UpsertPointsBuilder::new(collection_name, points))
                .await?;
        }

        Ok(())
    }

    async fn search(
        &self,
        _query_text: &str,
        query_vector: Vec<f32>,
        limit: usize,
        collection_name: &str,
        acl: &AclContext,
    ) -> Result<Vec<DocumentChunk>> {
        let vector_size = query_vector.len() as u64;
        self.ensure_collection(collection_name, vector_size).await?;

        let acl_filter = build_qdrant_acl_filter(acl);
        debug!(
            "ACL-filtered hybrid search on collection {} (tenant={}, mission={}, max={:?}, limit={})",
            collection_name, acl.tenant_id, acl.mission_id, acl.max_sensitivity, limit
        );

        // Vector Search candidate retrieval with mandatory upstream Qdrant ACL filter
        let request = QueryPointsBuilder::new(collection_name)
            .query(query_vector)
            .filter(acl_filter)
            .limit(limit as u64)
            .with_payload(true)
            .build();

        let search_result = self.client.query(request).await?;

        let mut chunks = Vec::new();
        for point in search_result.result {
            let payload = point.payload;

            let metadata = DocumentMetadata {
                source_path: get_str(&payload, "source_path"),
                file_name: get_str(&payload, "file_name"),
                pvc_name: get_str(&payload, "pvc_name"),
                file_size: get_i64(&payload, "file_size") as u64,
                last_modified: get_i64(&payload, "last_modified"),
                creation_date: get_i64(&payload, "creation_date"),
                file_hash: get_str(&payload, "file_hash"),
                folder_tags: get_str_list(&payload, "folder_tags"),
                inferred_tags: get_optional_str_list(&payload, "inferred_tags"),
                document_summary: get_optional_str(&payload, "document_summary"),
                detected_entities: get_optional_str_list(&payload, "detected_entities"),
            };

            chunks.push(DocumentChunk {
                content: get_str(&payload, "content"),
                metadata,
                embedding: None,
                score: Some(point.score),
            });
        }

        Ok(chunks)
    }

    async fn health_check(&self) -> Result<()> {
        // Check health of Qdrant client
        self.client.health_check().await?;
        Ok(())
    }

    async fn get_collection_info(&self, collection_name: &str) -> Result<serde_json::Value> {
        let exists = self.client.collection_exists(collection_name).await?;
        if !exists {
            return Ok(serde_json::json!({
                "exists": false,
                "collection_name": collection_name,
            }));
        }

        let response = self.client.collection_info(collection_name).await?;
        let info = response.result.unwrap_or_default();

        let status_str = info.status().as_str_name().to_string();

        Ok(serde_json::json!({
            "exists": true,
            "collection_name": collection_name,
            "points_count": info.points_count(),
            "indexed_vectors_count": info.indexed_vectors_count(),
            "segments_count": info.segments_count,
            "status": status_str,
        }))
    }
}

pub const AGENT_CAPABILITIES_COLLECTION: &str = "agent_capabilities";
pub const DEFAULT_CAPABILITY_VECTOR_SIZE: u64 = 384;

pub fn capability_point_id(actor_id: i64, capability_name: &str) -> String {
    use sha2::{Digest, Sha256};
    let hash = Sha256::digest(format!("cap:{}:{}", actor_id, capability_name).as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash[..16]);
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .to_string()
}

#[async_trait]
impl CapabilityVectorStore for QdrantVectorStore {
    async fn upsert_capability(
        &self,
        actor: &OperationalActor,
        capability: &FunctionalCapability,
        vector: Vec<f32>,
    ) -> Result<()> {
        let vector_size = if vector.is_empty() {
            DEFAULT_CAPABILITY_VECTOR_SIZE
        } else {
            vector.len() as u64
        };
        self.ensure_collection(AGENT_CAPABILITIES_COLLECTION, vector_size)
            .await?;

        let mut payload: HashMap<String, QdrantValue> = HashMap::new();
        payload.insert("actor_id".to_string(), actor.id.into());
        payload.insert("actor_name".to_string(), actor.name.clone().into());
        payload.insert("actor_type".to_string(), actor.actor_type.clone().into());
        payload.insert(
            "capability_name".to_string(),
            capability.capability_name.clone().into(),
        );
        let desc = capability.description.clone().unwrap_or_default();
        payload.insert("description".to_string(), desc.clone().into());
        payload.insert(
            "content".to_string(),
            format!("{}: {} - {}", actor.name, capability.capability_name, desc).into(),
        );
        payload.insert(
            "parameters_json".to_string(),
            capability.parameters.to_string().into(),
        );

        let point = PointStruct::new(
            capability_point_id(actor.id, &capability.capability_name),
            vector,
            payload,
        );

        self.client
            .upsert_points(UpsertPointsBuilder::new(
                AGENT_CAPABILITIES_COLLECTION,
                vec![point],
            ))
            .await?;

        Ok(())
    }

    async fn search_capabilities(
        &self,
        query_vector: Vec<f32>,
        limit: usize,
    ) -> Result<Vec<CapabilitySearchResult>> {
        let vector_size = if query_vector.is_empty() {
            DEFAULT_CAPABILITY_VECTOR_SIZE
        } else {
            query_vector.len() as u64
        };
        self.ensure_collection(AGENT_CAPABILITIES_COLLECTION, vector_size)
            .await?;

        let request = QueryPointsBuilder::new(AGENT_CAPABILITIES_COLLECTION)
            .query(query_vector)
            .limit(limit as u64)
            .with_payload(true)
            .build();

        let search_result = self.client.query(request).await?;
        let mut results = Vec::with_capacity(search_result.result.len());

        for point in search_result.result {
            let payload = point.payload;
            let params_str = get_str(&payload, "parameters_json");
            let parameters = serde_json::from_str(&params_str)
                .unwrap_or_else(|_| serde_json::Value::Object(serde_json::Map::new()));

            results.push(CapabilitySearchResult {
                actor_id: get_i64(&payload, "actor_id"),
                actor_name: get_str(&payload, "actor_name"),
                capability_name: get_str(&payload, "capability_name"),
                description: get_optional_str(&payload, "description").filter(|s| !s.is_empty()),
                parameters,
                score: point.score,
                sensitivity_level: "medium".to_string(),
                allowed: true,
                requires_human_gate: false,
                reason: None,
            });
        }

        Ok(results)
    }
}

impl QdrantVectorStore {
    async fn ensure_codebase_collection(&self, vector_size: u64) -> Result<()> {
        let size = if vector_size == 0 {
            DEFAULT_CODEBASE_VECTOR_SIZE
        } else {
            vector_size
        };

        let created = !self
            .client
            .collection_exists(CODEBASE_CONTEXT_COLLECTION)
            .await?;
        self.ensure_collection(CODEBASE_CONTEXT_COLLECTION, size)
            .await?;

        if created {
            for field in ["repo", "commit_sha", "artifact_type", "path"] {
                self.client
                    .create_field_index(
                        qdrant_client::qdrant::CreateFieldIndexCollectionBuilder::new(
                            CODEBASE_CONTEXT_COLLECTION,
                            field,
                            FieldType::Keyword,
                        ),
                    )
                    .await?;
            }
        }
        Ok(())
    }
}

pub fn build_codebase_filter(repo: Option<&str>, artifact_type: Option<&str>) -> Option<Filter> {
    let mut conditions = Vec::new();
    if let Some(r) = repo.map(str::trim).filter(|s| !s.is_empty()) {
        conditions.push(Condition::matches("repo", r.to_string()));
    }
    if let Some(at) = artifact_type.map(str::trim).filter(|s| !s.is_empty()) {
        conditions.push(Condition::matches("artifact_type", at.to_string()));
    }
    if conditions.is_empty() {
        None
    } else {
        Some(Filter::must(conditions))
    }
}

#[async_trait]
impl CodebaseVectorStore for QdrantVectorStore {
    async fn upsert_codebase_chunks(&self, chunks: Vec<CodebaseChunk>) -> Result<()> {
        if chunks.is_empty() {
            return Ok(());
        }

        let vector_size = chunks[0].embedding.len() as u64;
        self.ensure_codebase_collection(vector_size).await?;

        let mut points = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            let mut payload: HashMap<String, QdrantValue> = HashMap::new();
            payload.insert("repo".to_string(), chunk.repo.into());
            payload.insert("commit_sha".to_string(), chunk.commit_sha.into());
            payload.insert("path".to_string(), chunk.path.into());
            payload.insert("artifact_type".to_string(), chunk.artifact_type.into());
            payload.insert("chunk_index".to_string(), (chunk.chunk_index as i64).into());
            payload.insert("content".to_string(), chunk.content.into());

            if let Some(branch) = chunk.branch {
                payload.insert("branch".to_string(), branch.into());
            }
            if let Some(title) = chunk.title {
                payload.insert("title".to_string(), title.into());
            }
            if let Some(language) = chunk.language {
                payload.insert("language".to_string(), language.into());
            }

            points.push(PointStruct::new(chunk.id, chunk.embedding, payload));
        }

        self.client
            .upsert_points(UpsertPointsBuilder::new(CODEBASE_CONTEXT_COLLECTION, points).wait(true))
            .await?;

        Ok(())
    }

    async fn search_codebase(
        &self,
        query_vector: Vec<f32>,
        repo: Option<String>,
        artifact_type: Option<String>,
        limit: usize,
    ) -> Result<Vec<CodebaseSearchResult>> {
        let vector_size = query_vector.len() as u64;
        self.ensure_codebase_collection(vector_size).await?;

        let mut builder = QueryPointsBuilder::new(CODEBASE_CONTEXT_COLLECTION)
            .query(query_vector)
            .limit(limit as u64)
            .with_payload(true);

        if let Some(filter) = build_codebase_filter(repo.as_deref(), artifact_type.as_deref()) {
            builder = builder.filter(filter);
        }

        let search_result = self.client.query(builder.build()).await?;
        let mut results = Vec::with_capacity(search_result.result.len());

        for point in search_result.result {
            let payload = point.payload;
            results.push(CodebaseSearchResult {
                repo: get_str(&payload, "repo"),
                commit_sha: get_str(&payload, "commit_sha"),
                branch: get_optional_str(&payload, "branch").filter(|s| !s.is_empty()),
                path: get_str(&payload, "path"),
                artifact_type: get_str(&payload, "artifact_type"),
                title: get_optional_str(&payload, "title").filter(|s| !s.is_empty()),
                language: get_optional_str(&payload, "language").filter(|s| !s.is_empty()),
                chunk_index: get_i64(&payload, "chunk_index").max(0) as usize,
                content: get_str(&payload, "content"),
                score: point.score,
            });
        }

        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_capability_point_id_deterministic() {
        let id1 = capability_point_id(1, "semantic_search");
        let id2 = capability_point_id(1, "semantic_search");
        let id3 = capability_point_id(2, "semantic_search");

        assert_eq!(id1, id2);
        assert_ne!(id1, id3);
        assert!(uuid::Uuid::parse_str(&id1).is_ok());
        assert_eq!(AGENT_CAPABILITIES_COLLECTION, "agent_capabilities");
        assert_eq!(DEFAULT_CAPABILITY_VECTOR_SIZE, 384);
    }

    #[test]
    fn test_build_codebase_filter() {
        assert!(build_codebase_filter(None, None).is_none());
        assert!(build_codebase_filter(Some("   "), Some("")).is_none());

        let repo_only = build_codebase_filter(Some("JZacharie/Mnemosyne"), None).unwrap();
        assert_eq!(repo_only.must.len(), 1);

        let both =
            build_codebase_filter(Some("JZacharie/Mnemosyne"), Some("graph_report")).unwrap();
        assert_eq!(both.must.len(), 2);
    }

    #[test]
    fn test_acl_filter_fields_have_mandatory_payload_indexes() {
        let acl = AclContext::from_raw_headers(
            Some("section9"),
            Some("m-1"),
            Some("standard,public"),
            Some("agent-std"),
            Some("infra"),
            Some("docs"),
        )
        .unwrap();
        let filter = build_qdrant_acl_filter(&acl);

        let filter_fields: Vec<&str> = filter
            .must
            .iter()
            .filter_map(|condition| match &condition.condition_one_of {
                Some(qdrant_client::qdrant::condition::ConditionOneOf::Field(field)) => {
                    Some(field.key.as_str())
                }
                _ => None,
            })
            .collect();

        for field in ["sensitivity_level", "tenant_id", "folder_tags", "pvc_name"] {
            assert!(
                filter_fields.contains(&field),
                "ACL filter should reference {field}"
            );
            assert!(
                ACL_PAYLOAD_INDEX_FIELDS.contains(&field),
                "{field} is used in an ACL filter but has no payload index"
            );
        }
    }

    #[test]
    fn test_parse_qdrant_timeout_secs_defaults_and_overrides() {
        assert_eq!(parse_qdrant_timeout_secs(None), DEFAULT_QDRANT_TIMEOUT_SECS);
        assert_eq!(parse_qdrant_timeout_secs(Some("120")), 120);
        assert_eq!(parse_qdrant_timeout_secs(Some(" 45 ")), 45);
        assert_eq!(
            parse_qdrant_timeout_secs(Some("0")),
            DEFAULT_QDRANT_TIMEOUT_SECS
        );
        assert_eq!(
            parse_qdrant_timeout_secs(Some("not-a-number")),
            DEFAULT_QDRANT_TIMEOUT_SECS
        );
    }
}
