use crate::domain::governance::validate_in;
use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const CODEBASE_CONTEXT_COLLECTION: &str = "codebase_context";
pub const DEFAULT_CODEBASE_VECTOR_SIZE: u64 = 1024;
pub const DEFAULT_CODEBASE_CHUNK_CHARS: usize = 2000;
pub const MAX_ARTIFACTS_PER_INGEST: usize = 500;
pub const MAX_CODEBASE_SEARCH_LIMIT: usize = 50;

pub const VALID_ARTIFACT_TYPES: &[&str] = &[
    "adr",
    "schema",
    "architecture",
    "api_contract",
    "graph_report",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CodebaseArtifactInput {
    pub path: String,
    pub content: String,
    pub artifact_type: String,
    pub title: Option<String>,
    pub language: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestCodebaseRequest {
    pub repo: String,
    pub commit_sha: String,
    pub branch: Option<String>,
    pub artifacts: Vec<CodebaseArtifactInput>,
}

impl IngestCodebaseRequest {
    pub fn validate(&self) -> Result<()> {
        let repo = self.repo.trim();
        if repo.is_empty() {
            bail!("repo cannot be empty");
        }
        if repo.len() > 256 || repo.chars().any(char::is_whitespace) {
            bail!("repo must be a non-whitespace identifier under 256 characters");
        }

        let commit_sha = self.commit_sha.trim();
        if commit_sha.is_empty() {
            bail!("commit_sha cannot be empty");
        }
        if commit_sha.len() > 64
            || !commit_sha
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-')
        {
            bail!("commit_sha contains invalid characters");
        }

        if self.artifacts.is_empty() {
            bail!("artifacts cannot be empty");
        }
        if self.artifacts.len() > MAX_ARTIFACTS_PER_INGEST {
            bail!(
                "artifacts batch size {} exceeds maximum of {}",
                self.artifacts.len(),
                MAX_ARTIFACTS_PER_INGEST
            );
        }

        for (idx, artifact) in self.artifacts.iter().enumerate() {
            if normalize_artifact_path(&artifact.path).is_empty() {
                bail!("artifacts[{}].path cannot be empty", idx);
            }
            if artifact.content.trim().is_empty() {
                bail!("artifacts[{}].content cannot be empty", idx);
            }
            validate_in(
                artifact.artifact_type.trim(),
                VALID_ARTIFACT_TYPES,
                "artifact_type",
            )?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CodebaseChunk {
    pub id: String,
    pub repo: String,
    pub commit_sha: String,
    pub branch: Option<String>,
    pub path: String,
    pub artifact_type: String,
    pub title: Option<String>,
    pub language: Option<String>,
    pub chunk_index: usize,
    pub content: String,
    pub embedding: Vec<f32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CodebaseSearchResult {
    pub repo: String,
    pub commit_sha: String,
    pub branch: Option<String>,
    pub path: String,
    pub artifact_type: String,
    pub title: Option<String>,
    pub language: Option<String>,
    pub chunk_index: usize,
    pub content: String,
    pub score: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestCodebaseResponse {
    pub status: String,
    pub collection: String,
    pub repo: String,
    pub commit_sha: String,
    pub artifacts_received: usize,
    pub artifacts_deduplicated: usize,
    pub chunks_indexed: usize,
    pub duration_ms: u128,
}

pub fn normalize_artifact_path(path: &str) -> String {
    let mut normalized = path.trim();
    while let Some(stripped) = normalized
        .strip_prefix("./")
        .or_else(|| normalized.strip_prefix('/'))
    {
        normalized = stripped;
    }
    normalized.to_string()
}

/// Deterministic Qdrant point ID for deduplication by `(repo, path, commit_sha, chunk_index)`.
pub fn codebase_point_id(repo: &str, path: &str, commit_sha: &str, chunk_index: usize) -> String {
    let normalized_path = normalize_artifact_path(path);
    let key = format!(
        "codebase:{}:{}:{}:{}",
        repo.trim(),
        normalized_path,
        commit_sha.trim(),
        chunk_index
    );
    let hash = Sha256::digest(key.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash[..16]);
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .to_string()
}

/// Splits artifact text into chunks bounded by `max_chars`, preferring line boundaries.
pub fn chunk_artifact_content(content: &str, max_chars: usize) -> Vec<String> {
    let trimmed = content.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let limit = max_chars.max(100);
    if trimmed.chars().count() <= limit {
        return vec![trimmed.to_string()];
    }

    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut current_chars = 0usize;

    for line in trimmed.lines() {
        let line_chars = line.chars().count();
        if line_chars > limit {
            if !current.is_empty() {
                chunks.push(current.trim().to_string());
                current.clear();
                current_chars = 0;
            }
            let mut slice_buf = String::new();
            let mut slice_count = 0usize;
            for ch in line.chars() {
                slice_buf.push(ch);
                slice_count += 1;
                if slice_count >= limit {
                    chunks.push(slice_buf.trim().to_string());
                    slice_buf.clear();
                    slice_count = 0;
                }
            }
            if !slice_buf.trim().is_empty() {
                current = slice_buf;
                current_chars = current.chars().count();
            }
            continue;
        }

        let needed = if current.is_empty() {
            line_chars
        } else {
            line_chars + 1
        };
        if current_chars + needed > limit && !current.is_empty() {
            chunks.push(current.trim().to_string());
            current.clear();
            current_chars = 0;
        }
        if !current.is_empty() {
            current.push('\n');
            current_chars += 1;
        }
        current.push_str(line);
        current_chars += line_chars;
    }

    if !current.trim().is_empty() {
        chunks.push(current.trim().to_string());
    }

    chunks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_codebase_point_id_deduplication_is_deterministic() {
        let id1 = codebase_point_id("JZacharie/Mnemosyne", "./docs/adr/001.md", "abc1234", 0);
        let id2 = codebase_point_id("JZacharie/Mnemosyne", "docs/adr/001.md", "abc1234", 0);
        let id_diff_commit =
            codebase_point_id("JZacharie/Mnemosyne", "docs/adr/001.md", "def5678", 0);
        let id_diff_repo = codebase_point_id("JZacharie/Amaraki", "docs/adr/001.md", "abc1234", 0);
        let id_diff_chunk =
            codebase_point_id("JZacharie/Mnemosyne", "docs/adr/001.md", "abc1234", 1);

        assert_eq!(id1, id2);
        assert_ne!(id1, id_diff_commit);
        assert_ne!(id1, id_diff_repo);
        assert_ne!(id1, id_diff_chunk);
        assert!(uuid::Uuid::parse_str(&id1).is_ok());
    }

    #[test]
    fn test_ingest_request_validation() {
        let valid = IngestCodebaseRequest {
            repo: "JZacharie/Mnemosyne".to_string(),
            commit_sha: "a1b2c3d4".to_string(),
            branch: Some("main".to_string()),
            artifacts: vec![CodebaseArtifactInput {
                path: "graphify-out/GRAPH_REPORT.md".to_string(),
                content: "# Architecture Graph\nModule A -> Module B".to_string(),
                artifact_type: "graph_report".to_string(),
                title: Some("Graph Report".to_string()),
                language: Some("markdown".to_string()),
            }],
        };
        assert!(valid.validate().is_ok());

        let invalid_type = IngestCodebaseRequest {
            artifacts: vec![CodebaseArtifactInput {
                artifact_type: "unknown_type".to_string(),
                ..valid.artifacts[0].clone()
            }],
            ..valid.clone()
        };
        assert!(invalid_type.validate().is_err());

        let empty_repo = IngestCodebaseRequest {
            repo: "   ".to_string(),
            ..valid.clone()
        };
        assert!(empty_repo.validate().is_err());

        let empty_artifacts = IngestCodebaseRequest {
            artifacts: vec![],
            ..valid
        };
        assert!(empty_artifacts.validate().is_err());
    }

    #[test]
    fn test_chunk_artifact_content_splits_long_text() {
        let lines: Vec<String> = (0..30)
            .map(|i| format!("Line {}: some architectural constraint details", i))
            .collect();
        let text = lines.join("\n");
        let chunks = chunk_artifact_content(&text, 200);
        assert!(chunks.len() > 1);
        for chunk in &chunks {
            assert!(chunk.chars().count() <= 200);
        }
    }
}
