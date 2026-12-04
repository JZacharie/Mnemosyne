use crate::domain::entities::{DocumentChunk, DocumentMetadata};
use crate::domain::governance::{CapabilitySearchResult, FunctionalCapability, OperationalActor};
use crate::domain::ports::{CapabilityVectorStore, VectorStore};
use anyhow::Result;
use async_trait::async_trait;
use qdrant_client::qdrant::{
    CreateCollectionBuilder, Distance, FieldType, PointStruct, QueryPointsBuilder,
    UpsertPointsBuilder, Value as QdrantValue, VectorParamsBuilder,
};
use qdrant_client::Qdrant;
use std::collections::HashMap;
use tracing::{debug, info};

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

pub struct QdrantVectorStore {
    client: Qdrant,
}

impl QdrantVectorStore {
    pub async fn new(url: &str) -> Result<Self> {
        let client = Qdrant::from_url(url).build()?;
        Ok(Self { client })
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
        for chunk in chunks {
            if let Some(embedding) = chunk.embedding {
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

                if let Some(ref tags) = chunk.metadata.inferred_tags {
                    payload.insert("inferred_tags".to_string(), tags.clone().into());
                }
                if let Some(ref summary) = chunk.metadata.document_summary {
                    payload.insert("document_summary".to_string(), summary.clone().into());
                }
                if let Some(ref entities) = chunk.metadata.detected_entities {
                    payload.insert("detected_entities".to_string(), entities.clone().into());
                }

                points.push(PointStruct::new(
                    uuid::Uuid::new_v4().to_string(),
                    embedding,
                    payload,
                ));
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
    ) -> Result<Vec<DocumentChunk>> {
        let vector_size = query_vector.len() as u64;
        self.ensure_collection(collection_name, vector_size).await?;

        debug!(
            "Hybrid search on collection {} with limit {}",
            collection_name, limit
        );

        // Vector Search candidate retrieval for cross-encoder reranking
        let request = QueryPointsBuilder::new(collection_name)
            .query(query_vector)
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
}
