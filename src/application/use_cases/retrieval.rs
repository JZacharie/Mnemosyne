use crate::domain::acl::AclContext;
use crate::domain::entities::DocumentChunk;
use crate::domain::hybrid_rag::{rank_bm25, reciprocal_rank_fusion, DEFAULT_RRF_K};
use crate::domain::ports::{EmbeddingService, RerankingService, VectorStore};
use anyhow::Result;
use std::sync::Arc;
use tracing::{info, warn};

pub struct RetrievalUseCase {
    vector_store: Arc<dyn VectorStore>,
    embedding_service: Arc<dyn EmbeddingService>,
    reranking_service: Arc<dyn RerankingService>,
}

impl RetrievalUseCase {
    pub fn new(
        vector_store: Arc<dyn VectorStore>,
        embedding_service: Arc<dyn EmbeddingService>,
        reranking_service: Arc<dyn RerankingService>,
    ) -> Self {
        Self {
            vector_store,
            embedding_service,
            reranking_service,
        }
    }

    pub async fn execute(
        &self,
        query: &str,
        collection_name: &str,
        acl: &AclContext,
    ) -> Result<Vec<DocumentChunk>> {
        self.execute_with_acl(query, collection_name, 5, acl).await
    }

    /// Executes retrieval with mandatory upstream engine-level ACL/RBAC filtering BEFORE reranking.
    /// Zero post-hoc filtering: `acl` is passed directly into `VectorStore::search`.
    pub async fn execute_with_acl(
        &self,
        query: &str,
        collection_name: &str,
        limit: usize,
        acl: &AclContext,
    ) -> Result<Vec<DocumentChunk>> {
        let effective_limit = limit.clamp(1, 50);
        let candidate_limit = (effective_limit * 2).max(50);
        info!(
            "Retrieving documents for query: {} (tenant={}, mission={}, max={:?}, limit={})",
            query, acl.tenant_id, acl.mission_id, acl.max_sensitivity, effective_limit
        );

        let query_embeddings = self
            .embedding_service
            .generate_embeddings(vec![query.to_string()])
            .await?;
        let query_vector = query_embeddings
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("No embedding generated"))?;

        let results = self
            .vector_store
            .search(query, query_vector, candidate_limit, collection_name, acl)
            .await?;

        if results.is_empty() {
            return Ok(vec![]);
        }

        // Hybrid Dense + Sparse BM25 fusion via Reciprocal Rank Fusion (RRF, k=60) before local reranking (#93)
        let bm25_ranked = rank_bm25(query, &results);
        let fused = reciprocal_rank_fusion(&[results, bm25_ranked], DEFAULT_RRF_K);

        let reranked = match self
            .reranking_service
            .rerank(query, fused.clone(), effective_limit)
            .await
        {
            Ok(reranked_docs) => reranked_docs,
            Err(e) => {
                warn!(
                    "Reranker unavailable ({}), falling back to top-{} ACL-filtered RRF results",
                    e, effective_limit
                );
                fused.into_iter().take(effective_limit).collect()
            }
        };

        Ok(reranked)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::entities::{DocumentChunk, DocumentMetadata};
    use crate::domain::ports::{EmbeddingService, RerankingService, VectorStore};
    use anyhow::Result;
    use async_trait::async_trait;
    use mockall::mock;

    mock! {
        pub VectorStoreImpl {}
        #[async_trait]
        impl VectorStore for VectorStoreImpl {
            async fn save_chunks(&self, chunks: Vec<DocumentChunk>, collection_name: &str) -> Result<()>;
            async fn search(&self, query_text: &str, query_vector: Vec<f32>, limit: usize, collection_name: &str, acl: &AclContext) -> Result<Vec<DocumentChunk>>;
            async fn health_check(&self) -> Result<()>;
            async fn get_collection_info(&self, collection_name: &str) -> Result<serde_json::Value>;
        }
    }

    fn test_acl() -> AclContext {
        AclContext::new(
            "section9",
            "m-20261224-0001",
            "agent-ishikawa",
            vec!["standard".into(), "public".into()],
            vec![],
            vec![],
        )
        .unwrap()
    }

    mock! {
        pub EmbeddingServiceImpl {}
        #[async_trait]
        impl EmbeddingService for EmbeddingServiceImpl {
            async fn generate_embeddings(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>>;
        }
    }

    mock! {
        pub RerankingServiceImpl {}
        #[async_trait]
        impl RerankingService for RerankingServiceImpl {
            async fn rerank(&self, query: &str, documents: Vec<DocumentChunk>, top_n: usize) -> Result<Vec<DocumentChunk>>;
        }
    }

    fn make_doc(content: &str, score: f32) -> DocumentChunk {
        DocumentChunk {
            content: content.to_string(),
            metadata: DocumentMetadata {
                source_path: format!("path/{}", content),
                file_name: content.to_string(),
                pvc_name: "pvc".to_string(),
                file_size: 100,
                last_modified: 0,
                creation_date: 0,
                file_hash: "hash".to_string(),
                folder_tags: vec![],
                inferred_tags: None,
                document_summary: None,
                detected_entities: None,
            },
            embedding: None,
            score: Some(score),
        }
    }

    #[tokio::test]
    async fn test_retrieval_pipeline() {
        let mut mock_vs = MockVectorStoreImpl::new();
        let mut mock_es = MockEmbeddingServiceImpl::new();
        let mut mock_rs = MockRerankingServiceImpl::new();

        mock_es
            .expect_generate_embeddings()
            .returning(|_| Ok(vec![vec![0.1, 0.2]]));

        mock_vs
            .expect_search()
            .withf(|_, _, _, _, acl| {
                acl.tenant_id == "section9" && acl.mission_id == "m-20261224-0001"
            })
            .returning(|_, _, _, _, _| Ok(vec![make_doc("doc1", 0.8)]));

        mock_rs.expect_rerank().returning(|_, docs, _| Ok(docs));

        let use_case =
            RetrievalUseCase::new(Arc::new(mock_vs), Arc::new(mock_es), Arc::new(mock_rs));

        let results = use_case.execute("query", "col", &test_acl()).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].content, "doc1");
    }

    #[tokio::test]
    async fn test_retrieval_empty_results() {
        let mut mock_vs = MockVectorStoreImpl::new();
        let mut mock_es = MockEmbeddingServiceImpl::new();
        let mut mock_rs = MockRerankingServiceImpl::new();

        mock_es
            .expect_generate_embeddings()
            .returning(|_| Ok(vec![vec![0.1, 0.2]]));

        mock_vs
            .expect_search()
            .returning(|_, _, _, _, _| Ok(vec![]));

        // rerank should NOT be called when vector store returns empty
        mock_rs.expect_rerank().never();

        let use_case =
            RetrievalUseCase::new(Arc::new(mock_vs), Arc::new(mock_es), Arc::new(mock_rs));

        let results = use_case.execute("query", "col", &test_acl()).await.unwrap();
        assert!(results.is_empty());
    }

    #[tokio::test]
    async fn test_retrieval_embedding_failure() {
        let mut mock_es = MockEmbeddingServiceImpl::new();
        mock_es
            .expect_generate_embeddings()
            .returning(|_| Err(anyhow::anyhow!("Embedding service unavailable")));

        let use_case = RetrievalUseCase::new(
            Arc::new(MockVectorStoreImpl::new()),
            Arc::new(mock_es),
            Arc::new(MockRerankingServiceImpl::new()),
        );

        let result = use_case.execute("query", "col", &test_acl()).await;
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Embedding service unavailable"));
    }

    #[tokio::test]
    async fn test_retrieval_no_embedding_generated() {
        let mut mock_es = MockEmbeddingServiceImpl::new();
        mock_es
            .expect_generate_embeddings()
            .returning(|_| Ok(vec![]));

        let use_case = RetrievalUseCase::new(
            Arc::new(MockVectorStoreImpl::new()),
            Arc::new(mock_es),
            Arc::new(MockRerankingServiceImpl::new()),
        );

        let result = use_case.execute("query", "col", &test_acl()).await;
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No embedding generated"));
    }

    #[tokio::test]
    async fn test_retrieval_rerank_failure() {
        let mut mock_vs = MockVectorStoreImpl::new();
        let mut mock_es = MockEmbeddingServiceImpl::new();
        let mut mock_rs = MockRerankingServiceImpl::new();

        mock_es
            .expect_generate_embeddings()
            .returning(|_| Ok(vec![vec![0.1, 0.2]]));

        mock_vs
            .expect_search()
            .returning(|_, _, _, _, _| Ok(vec![make_doc("doc1", 0.8)]));

        mock_rs
            .expect_rerank()
            .returning(|_, _, _| Err(anyhow::anyhow!("Reranker unavailable")));

        let use_case =
            RetrievalUseCase::new(Arc::new(mock_vs), Arc::new(mock_es), Arc::new(mock_rs));

        let result = use_case.execute("query", "col", &test_acl()).await;
        assert!(result.is_ok());
        let docs = result.unwrap();
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0].content, "doc1");
    }

    #[tokio::test]
    async fn test_retrieval_multiple_results_reranked() {
        let mut mock_vs = MockVectorStoreImpl::new();
        let mut mock_es = MockEmbeddingServiceImpl::new();
        let mut mock_rs = MockRerankingServiceImpl::new();

        mock_es
            .expect_generate_embeddings()
            .returning(|_| Ok(vec![vec![0.1, 0.2]]));

        mock_vs.expect_search().returning(|_, _, _, _, _| {
            Ok(vec![
                make_doc("a", 0.5),
                make_doc("b", 0.7),
                make_doc("c", 0.3),
            ])
        });

        mock_rs
            .expect_rerank()
            .withf(|_, docs, top_n| docs.len() == 3 && *top_n == 5)
            .returning(|_, mut docs, _| {
                docs.sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap());
                Ok(docs)
            });

        let use_case =
            RetrievalUseCase::new(Arc::new(mock_vs), Arc::new(mock_es), Arc::new(mock_rs));

        let results = use_case.execute("query", "col", &test_acl()).await.unwrap();
        assert_eq!(results.len(), 3);
    }

    #[tokio::test]
    async fn test_retrieval_execute_with_limit() {
        let mut mock_vs = MockVectorStoreImpl::new();
        let mut mock_es = MockEmbeddingServiceImpl::new();
        let mut mock_rs = MockRerankingServiceImpl::new();

        mock_es
            .expect_generate_embeddings()
            .returning(|_| Ok(vec![vec![0.1, 0.2]]));

        mock_vs
            .expect_search()
            .withf(|_, _, limit, _, _| *limit == 50)
            .returning(|_, _, _, _, _| {
                Ok((0..25)
                    .map(|i| make_doc(&format!("doc{i}"), 0.9 - (i as f32 * 0.01)))
                    .collect())
            });

        mock_rs
            .expect_rerank()
            .withf(|_, docs, top_n| docs.len() == 25 && *top_n == 20)
            .returning(|_, docs, top_n| Ok(docs.into_iter().take(top_n).collect()));

        let use_case =
            RetrievalUseCase::new(Arc::new(mock_vs), Arc::new(mock_es), Arc::new(mock_rs));

        let results = use_case
            .execute_with_acl("query", "col", 20, &test_acl())
            .await
            .unwrap();
        assert_eq!(results.len(), 20);
    }
}
