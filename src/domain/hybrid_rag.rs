//! Hybrid RAG v2 Engine (JZacharie/Mnemosyne#93):
//! - Native Dense + Sparse BM25 lexical scoring
//! - Reciprocal Rank Fusion (RRF, k = 60)
//! - Qdrant zero-downtime collection alias specification (`mnemosyne_live` -> `mnemosyne_knowledge_v2`)
//! - RAGAS Triad quality gates (Context Relevance, Groundedness, Answer Relevance)

use crate::domain::entities::DocumentChunk;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

pub const DEFAULT_RRF_K: f32 = 60.0;
pub const QDRANT_LIVE_ALIAS: &str = "mnemosyne_live";
pub const QDRANT_V2_COLLECTION: &str = "mnemosyne_knowledge_v2";
pub const BGE_M3_DENSE_DIM: usize = 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QdrantHybridCollectionSpec {
    pub alias: String,
    pub collection_name: String,
    pub dense_dim: usize,
    pub sparse_bm25_enabled: bool,
    pub mandatory_payload_indexes: Vec<String>,
}

impl Default for QdrantHybridCollectionSpec {
    fn default() -> Self {
        Self {
            alias: QDRANT_LIVE_ALIAS.to_string(),
            collection_name: QDRANT_V2_COLLECTION.to_string(),
            dense_dim: BGE_M3_DENSE_DIM,
            sparse_bm25_enabled: true,
            mandatory_payload_indexes: vec![
                "tenant_id".into(),
                "memory_tier".into(),
                "sensitivity".into(),
                "acl_roles".into(),
                "is_active".into(),
                "valid_from".into(),
                "valid_to".into(),
                "source_repo".into(),
                "citation_uri".into(),
            ],
        }
    }
}

/// RAG Triad quality evaluation metrics (T-RAG-04).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct RagasTriadMetrics {
    pub context_relevance: f32,
    pub groundedness: f32,
    pub answer_relevance: f32,
}

impl RagasTriadMetrics {
    /// Enforces Section 9 V1 production thresholds (`context_relevance >= 0.85`, `groundedness >= 0.90`).
    pub fn passes_v1_gate(&self) -> bool {
        self.context_relevance >= 0.85 && self.groundedness >= 0.90 && self.answer_relevance >= 0.80
    }
}

fn tokenize(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric() && c != '_' && c != '-' && c != ':' && c != '.')
        .map(|t| {
            t.trim_matches(|c: char| !c.is_alphanumeric())
                .to_ascii_lowercase()
        })
        .filter(|t| t.len() >= 2)
        .collect()
}

/// Ranks candidate chunks using BM25 (`k1 = 1.5`, `b = 0.75`) to boost exact identifiers
/// (K8s service names, ADR codes, HTTP error codes) alongside dense semantic vectors.
pub fn rank_bm25(query: &str, candidates: &[DocumentChunk]) -> Vec<DocumentChunk> {
    if candidates.is_empty() {
        return vec![];
    }
    let query_terms: Vec<String> = tokenize(query);
    if query_terms.is_empty() {
        return candidates.to_vec();
    }

    let docs_tokens: Vec<Vec<String>> = candidates.iter().map(|c| tokenize(&c.content)).collect();
    let n = docs_tokens.len() as f32;
    let avg_dl = (docs_tokens.iter().map(|t| t.len()).sum::<usize>() as f32 / n).max(1.0);

    let mut df: HashMap<&str, usize> = HashMap::new();
    for tokens in &docs_tokens {
        let unique: HashSet<&str> = tokens.iter().map(String::as_str).collect();
        for term in unique {
            *df.entry(term).or_insert(0) += 1;
        }
    }

    let k1 = 1.5_f32;
    let b = 0.75_f32;

    let mut scored: Vec<(f32, DocumentChunk)> = candidates
        .iter()
        .zip(docs_tokens.iter())
        .map(|(chunk, tokens)| {
            let dl = tokens.len() as f32;
            let mut tf: HashMap<&str, usize> = HashMap::new();
            for t in tokens {
                *tf.entry(t.as_str()).or_insert(0) += 1;
            }
            let mut score = 0.0_f32;
            for q in &query_terms {
                let f = *tf.get(q.as_str()).unwrap_or(&0) as f32;
                if f == 0.0 {
                    continue;
                }
                let doc_freq = *df.get(q.as_str()).unwrap_or(&0) as f32;
                let idf = ((n - doc_freq + 0.5) / (doc_freq + 0.5) + 1.0).ln();
                let denom = f + k1 * (1.0 - b + b * (dl / avg_dl));
                score += idf * ((f * (k1 + 1.0)) / denom);
            }
            let mut out = chunk.clone();
            out.score = Some(score);
            (score, out)
        })
        .collect();

    scored.sort_by(|a, b| b.0.total_cmp(&a.0));
    scored.into_iter().map(|(_, c)| c).collect()
}

/// Reciprocal Rank Fusion (`RRF`, default `k = 60.0`) merging multiple ranked candidate lists
/// (e.g., Dense vector ANN + Sparse BM25 + Bi-Temporal Knowledge Graph) into a single deduplicated ranking.
pub fn reciprocal_rank_fusion(ranked_lists: &[Vec<DocumentChunk>], k: f32) -> Vec<DocumentChunk> {
    let effective_k = if k > 0.0 { k } else { DEFAULT_RRF_K };
    let mut scores: HashMap<(String, String), f32> = HashMap::new();
    let mut chunks: HashMap<(String, String), DocumentChunk> = HashMap::new();

    for list in ranked_lists {
        for (rank_idx, chunk) in list.iter().enumerate() {
            let key = (chunk.metadata.source_path.clone(), chunk.content.clone());
            let contrib = 1.0 / (effective_k + (rank_idx as f32) + 1.0);
            *scores.entry(key.clone()).or_insert(0.0) += contrib;
            chunks.entry(key).or_insert_with(|| chunk.clone());
        }
    }

    let mut merged: Vec<(f32, DocumentChunk)> = scores
        .into_iter()
        .filter_map(|(key, rrf_score)| {
            chunks.remove(&key).map(|mut c| {
                c.score = Some(rrf_score);
                (rrf_score, c)
            })
        })
        .collect();

    merged.sort_by(|a, b| b.0.total_cmp(&a.0));
    merged.into_iter().map(|(_, c)| c).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::entities::DocumentMetadata;

    fn mk_chunk(path: &str, content: &str, score: f32) -> DocumentChunk {
        DocumentChunk {
            content: content.to_string(),
            metadata: DocumentMetadata {
                source_path: path.to_string(),
                file_name: path.to_string(),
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

    #[test]
    fn test_hybrid_bm25_rrf_boosts_exact_identifier_match() {
        let generic = mk_chunk(
            "docs/overview.md",
            "General overview of platform architecture",
            0.90,
        );
        let exact = mk_chunk(
            "docs/adr-042.md",
            "ADR-042 enforces s9-exec-sensitive zero-egress NetworkPolicy on jo3",
            0.78,
        );

        let dense = vec![generic.clone(), exact.clone()];
        let bm25 = rank_bm25("ADR-042 s9-exec-sensitive", &dense);
        assert_eq!(bm25[0].metadata.source_path, "docs/adr-042.md");

        let fused = reciprocal_rank_fusion(&[dense, bm25.clone(), bm25], DEFAULT_RRF_K);
        assert_eq!(fused.len(), 2);
        assert_eq!(fused[0].metadata.source_path, "docs/adr-042.md");
    }

    #[test]
    fn test_ragas_triad_v1_gate_and_qdrant_spec() {
        let spec = QdrantHybridCollectionSpec::default();
        assert_eq!(spec.alias, "mnemosyne_live");
        assert_eq!(spec.collection_name, "mnemosyne_knowledge_v2");
        assert_eq!(spec.dense_dim, 1024);
        assert!(spec.sparse_bm25_enabled);
        assert!(spec
            .mandatory_payload_indexes
            .contains(&"acl_roles".to_string()));

        let ok = RagasTriadMetrics {
            context_relevance: 0.88,
            groundedness: 0.92,
            answer_relevance: 0.85,
        };
        assert!(ok.passes_v1_gate());

        let low = RagasTriadMetrics {
            context_relevance: 0.80,
            groundedness: 0.92,
            answer_relevance: 0.85,
        };
        assert!(!low.passes_v1_gate());
    }
}
