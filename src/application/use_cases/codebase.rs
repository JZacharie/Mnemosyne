use crate::domain::codebase::{
    chunk_artifact_content, codebase_point_id, normalize_artifact_path, CodebaseChunk,
    CodebaseSearchResult, IngestCodebaseRequest, IngestCodebaseResponse,
    CODEBASE_CONTEXT_COLLECTION, DEFAULT_CODEBASE_CHUNK_CHARS, MAX_CODEBASE_SEARCH_LIMIT,
    VALID_ARTIFACT_TYPES,
};
use crate::domain::governance::validate_in;
use crate::domain::ports::{CodebaseVectorStore, EmbeddingService};
use anyhow::{bail, Result};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;
use tracing::{info, warn};

pub struct CodebaseUseCase {
    vector_store: Arc<dyn CodebaseVectorStore>,
    embedding_service: Arc<dyn EmbeddingService>,
}

impl CodebaseUseCase {
    pub fn new(
        vector_store: Arc<dyn CodebaseVectorStore>,
        embedding_service: Arc<dyn EmbeddingService>,
    ) -> Self {
        Self {
            vector_store,
            embedding_service,
        }
    }

    pub async fn ingest(&self, req: IngestCodebaseRequest) -> Result<IngestCodebaseResponse> {
        let start = Instant::now();
        req.validate()?;

        let repo = req.repo.trim().to_string();
        let commit_sha = req.commit_sha.trim().to_string();
        let branch = req
            .branch
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let artifacts_received = req.artifacts.len();

        // Deduplicate by (repo, normalized_path, commit_sha) within the batch
        let mut seen_keys: HashSet<(String, String, String)> = HashSet::new();
        let mut unique_artifacts = Vec::with_capacity(artifacts_received);
        let mut artifacts_deduplicated = 0usize;

        for artifact in req.artifacts {
            let norm_path = normalize_artifact_path(&artifact.path);
            let dedup_key = (repo.clone(), norm_path.clone(), commit_sha.clone());
            if !seen_keys.insert(dedup_key) {
                artifacts_deduplicated += 1;
                continue;
            }
            unique_artifacts.push((norm_path, artifact));
        }

        let mut pending_chunks: Vec<(CodebaseChunk, String)> = Vec::new();
        for (norm_path, artifact) in unique_artifacts {
            let artifact_type = artifact.artifact_type.trim().to_string();
            let title = artifact
                .title
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let language = artifact
                .language
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);

            let chunks = chunk_artifact_content(&artifact.content, DEFAULT_CODEBASE_CHUNK_CHARS);
            for (chunk_index, chunk_text) in chunks.into_iter().enumerate() {
                let embedding_input = format!(
                    "[repo: {}] [type: {}] [path: {}]\n{}",
                    repo, artifact_type, norm_path, chunk_text
                );
                let point_id = codebase_point_id(&repo, &norm_path, &commit_sha, chunk_index);
                let chunk = CodebaseChunk {
                    id: point_id,
                    repo: repo.clone(),
                    commit_sha: commit_sha.clone(),
                    branch: branch.clone(),
                    path: norm_path.clone(),
                    artifact_type: artifact_type.clone(),
                    title: title.clone(),
                    language: language.clone(),
                    chunk_index,
                    content: chunk_text,
                    embedding: Vec::new(),
                };
                pending_chunks.push((chunk, embedding_input));
            }
        }

        if pending_chunks.is_empty() {
            bail!("No indexable chunks produced from artifacts");
        }

        let texts: Vec<String> = pending_chunks.iter().map(|(_, t)| t.clone()).collect();
        let embeddings = self.embedding_service.generate_embeddings(texts).await?;

        if embeddings.len() != pending_chunks.len() {
            bail!(
                "Embedding count mismatch: expected {}, got {}",
                pending_chunks.len(),
                embeddings.len()
            );
        }

        let chunks_with_vectors: Vec<CodebaseChunk> = pending_chunks
            .into_iter()
            .zip(embeddings)
            .map(|((mut chunk, _), vector)| {
                chunk.embedding = vector;
                chunk
            })
            .collect();

        let chunks_indexed = chunks_with_vectors.len();
        self.vector_store
            .upsert_codebase_chunks(chunks_with_vectors)
            .await?;

        let duration_ms = start.elapsed().as_millis();
        info!(
            repo = %repo,
            commit_sha = %commit_sha,
            artifacts_received,
            artifacts_deduplicated,
            chunks_indexed,
            duration_ms,
            "Ingested brownfield codebase context into Qdrant"
        );

        Ok(IngestCodebaseResponse {
            status: "ingested".to_string(),
            collection: CODEBASE_CONTEXT_COLLECTION.to_string(),
            repo,
            commit_sha,
            artifacts_received,
            artifacts_deduplicated,
            chunks_indexed,
            duration_ms,
        })
    }

    pub async fn search(
        &self,
        query: &str,
        repo: Option<String>,
        artifact_type: Option<String>,
        limit: usize,
    ) -> Result<Vec<CodebaseSearchResult>> {
        let start = Instant::now();
        let trimmed_query = query.trim();
        if trimmed_query.is_empty() {
            bail!("query 'q' cannot be empty for codebase search");
        }

        let clean_artifact_type = match artifact_type
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(at) => {
                validate_in(at, VALID_ARTIFACT_TYPES, "artifact_type")?;
                Some(at.to_string())
            }
            None => None,
        };

        let clean_repo = repo
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let bounded_limit = limit.clamp(1, MAX_CODEBASE_SEARCH_LIMIT);

        let embeddings = self
            .embedding_service
            .generate_embeddings(vec![trimmed_query.to_string()])
            .await?;
        let query_vector = embeddings
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("No embedding generated for codebase search query"))?;

        let results = self
            .vector_store
            .search_codebase(
                query_vector,
                clean_repo.clone(),
                clean_artifact_type.clone(),
                bounded_limit,
            )
            .await?;

        let duration_ms = start.elapsed().as_millis();
        if duration_ms > 200 {
            warn!(
                duration_ms,
                repo = ?clean_repo,
                artifact_type = ?clean_artifact_type,
                results_count = results.len(),
                "Codebase context search exceeded 200ms target latency"
            );
        } else {
            info!(
                duration_ms,
                repo = ?clean_repo,
                artifact_type = ?clean_artifact_type,
                results_count = results.len(),
                "Codebase context search completed"
            );
        }

        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::codebase::CodebaseArtifactInput;
    use async_trait::async_trait;
    use mockall::mock;

    mock! {
        pub CodebaseVectorStoreImpl {}
        #[async_trait]
        impl CodebaseVectorStore for CodebaseVectorStoreImpl {
            async fn upsert_codebase_chunks(&self, chunks: Vec<CodebaseChunk>) -> Result<()>;
            async fn search_codebase(
                &self,
                query_vector: Vec<f32>,
                repo: Option<String>,
                artifact_type: Option<String>,
                limit: usize,
            ) -> Result<Vec<CodebaseSearchResult>>;
        }
    }

    mock! {
        pub EmbeddingServiceImpl {}
        #[async_trait]
        impl EmbeddingService for EmbeddingServiceImpl {
            async fn generate_embeddings(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>>;
        }
    }

    #[tokio::test]
    async fn test_ingest_deduplicates_by_repo_path_commit_sha() {
        let mut mock_store = MockCodebaseVectorStoreImpl::new();
        let mut mock_embedder = MockEmbeddingServiceImpl::new();

        mock_embedder
            .expect_generate_embeddings()
            .times(1)
            .returning(|texts| Ok(texts.iter().map(|_| vec![0.1, 0.2, 0.3]).collect()));

        mock_store
            .expect_upsert_codebase_chunks()
            .times(1)
            .withf(|chunks| {
                chunks.len() == 2
                    && chunks[0].path == "docs/adr/001.md"
                    && chunks[1].path == "migrations/001_init.sql"
                    && chunks[0].id
                        == codebase_point_id("JZacharie/Mnemosyne", "docs/adr/001.md", "abc1234", 0)
            })
            .returning(|_| Ok(()));

        let use_case = CodebaseUseCase::new(Arc::new(mock_store), Arc::new(mock_embedder));

        let req = IngestCodebaseRequest {
            repo: "JZacharie/Mnemosyne".to_string(),
            commit_sha: "abc1234".to_string(),
            branch: Some("main".to_string()),
            artifacts: vec![
                CodebaseArtifactInput {
                    path: "./docs/adr/001.md".to_string(),
                    content: "ADR-001: Use Qdrant for RAG".to_string(),
                    artifact_type: "adr".to_string(),
                    title: Some("ADR 001".to_string()),
                    language: Some("markdown".to_string()),
                },
                CodebaseArtifactInput {
                    path: "docs/adr/001.md".to_string(),
                    content: "ADR-001 duplicate".to_string(),
                    artifact_type: "adr".to_string(),
                    title: None,
                    language: None,
                },
                CodebaseArtifactInput {
                    path: "migrations/001_init.sql".to_string(),
                    content: "CREATE TABLE users (id UUID PRIMARY KEY);".to_string(),
                    artifact_type: "schema".to_string(),
                    title: None,
                    language: Some("sql".to_string()),
                },
            ],
        };

        let resp = use_case.ingest(req).await.unwrap();
        assert_eq!(resp.status, "ingested");
        assert_eq!(resp.collection, "codebase_context");
        assert_eq!(resp.artifacts_received, 3);
        assert_eq!(resp.artifacts_deduplicated, 1);
        assert_eq!(resp.chunks_indexed, 2);
    }

    #[tokio::test]
    async fn test_search_filters_by_repo_and_artifact_type() {
        let mut mock_store = MockCodebaseVectorStoreImpl::new();
        let mut mock_embedder = MockEmbeddingServiceImpl::new();

        mock_embedder
            .expect_generate_embeddings()
            .times(1)
            .returning(|_| Ok(vec![vec![0.4, 0.5, 0.6]]));

        mock_store
            .expect_search_codebase()
            .times(1)
            .withf(|vec, repo, artifact_type, limit| {
                vec == &[0.4, 0.5, 0.6]
                    && repo.as_deref() == Some("JZacharie/Mnemosyne")
                    && artifact_type.as_deref() == Some("architecture")
                    && *limit == 5
            })
            .returning(|_, _, _, _| {
                Ok(vec![CodebaseSearchResult {
                    repo: "JZacharie/Mnemosyne".to_string(),
                    commit_sha: "abc1234".to_string(),
                    branch: Some("main".to_string()),
                    path: "DOCUMENTATION.md".to_string(),
                    artifact_type: "architecture".to_string(),
                    title: Some("Architecture".to_string()),
                    language: Some("markdown".to_string()),
                    chunk_index: 0,
                    content: "Hexagonal architecture with Qdrant and Postgres".to_string(),
                    score: 0.92,
                }])
            });

        let use_case = CodebaseUseCase::new(Arc::new(mock_store), Arc::new(mock_embedder));
        let results = use_case
            .search(
                "hexagonal architecture",
                Some("JZacharie/Mnemosyne".to_string()),
                Some("architecture".to_string()),
                5,
            )
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].repo, "JZacharie/Mnemosyne");
        assert_eq!(results[0].artifact_type, "architecture");
    }

    #[tokio::test]
    async fn test_search_rejects_empty_query_and_invalid_artifact_type() {
        let mock_store = MockCodebaseVectorStoreImpl::new();
        let mock_embedder = MockEmbeddingServiceImpl::new();
        let use_case = CodebaseUseCase::new(Arc::new(mock_store), Arc::new(mock_embedder));

        assert!(use_case.search("   ", None, None, 5).await.is_err());
        assert!(use_case
            .search("architecture", None, Some("invalid_type".to_string()), 5)
            .await
            .is_err());
    }

    #[tokio::test]
    #[ignore = "requires live Qdrant and TEI embedder"]
    async fn test_live_qdrant_codebase_ingest_and_search() {
        use crate::infrastructure::embedding::tei::TEIService;
        use crate::infrastructure::repositories::qdrant::QdrantVectorStore;

        let qdrant_url = std::env::var("QDRANT_URL")
            .unwrap_or_else(|_| "http://qdrant.qdrant.svc.cluster.local:6334".to_string());
        let tei_url = std::env::var("TEI_EMBEDDER_URL").unwrap_or_else(|_| {
            "http://mnemosyne-tei-embedder.mnemosyne.svc.cluster.local".to_string()
        });

        let store = Arc::new(QdrantVectorStore::new(&qdrant_url).await.unwrap());
        let embedder = Arc::new(TEIService::new(
            tei_url,
            "http://localhost:8081".to_string(),
        ));
        let use_case = CodebaseUseCase::new(store, embedder);

        let test_repo = "JZacharie/Mnemosyne-qa-69";
        let req = IngestCodebaseRequest {
            repo: test_repo.to_string(),
            commit_sha: "qa69test".to_string(),
            branch: Some("feat/issue-69-codebase-context".to_string()),
            artifacts: vec![
                CodebaseArtifactInput {
                    path: "docs/adr/001.md".to_string(),
                    content: "ADR-001: Mnemosyne uses Qdrant codebase_context for brownfield architectural anchoring.".to_string(),
                    artifact_type: "adr".to_string(),
                    title: Some("ADR 001".to_string()),
                    language: Some("markdown".to_string()),
                },
                CodebaseArtifactInput {
                    path: "./docs/adr/001.md".to_string(),
                    content: "ADR-001 duplicate".to_string(),
                    artifact_type: "adr".to_string(),
                    title: None,
                    language: None,
                },
            ],
        };

        let ingest_resp = use_case.ingest(req).await.unwrap();
        assert_eq!(ingest_resp.artifacts_deduplicated, 1);
        assert_eq!(ingest_resp.chunks_indexed, 1);

        let search_start = Instant::now();
        let results = use_case
            .search(
                "brownfield architectural anchoring",
                Some(test_repo.to_string()),
                Some("adr".to_string()),
                5,
            )
            .await
            .unwrap();
        let search_ms = search_start.elapsed().as_millis();
        println!(
            "Live codebase search latency: {} ms, results: {}",
            search_ms,
            results.len()
        );
        assert!(!results.is_empty());
        assert_eq!(results[0].repo, test_repo);
        assert!(
            search_ms < 200,
            "Search latency {}ms exceeded 200ms",
            search_ms
        );
    }
}
