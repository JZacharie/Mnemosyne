//! Private xpool Documents RAG Indexing, Non-Blocking GPU Backpressure,
//! MCP Search Tool Specs & Signed HTTPS Share Links (JZacharie/Mnemosyne#98).

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub const PRIVATE_DOCS_ACL_ROLE: &str = "private_documents";
pub const DEFAULT_MAX_FILE_BYTES: u64 = 50 * 1024 * 1024; // 50 MiB
pub const DEFAULT_MAX_CONCURRENT_FILES: usize = 2;
pub const DEFAULT_FILE_TIMEOUT_SECS: u64 = 60;
pub const DEFAULT_GPU_VRAM_YIELD_PCT: f32 = 80.0;

const EXCLUDED_EXTENSIONS: &[&str] = &[
    "iso", "zip", "tar", "gz", "7z", "rar", "mp4", "mkv", "avi", "mov", "mp3", "wav", "exe", "dll",
    "msi", "bin", "dmg", "img", "vmdk", "qcow2", "tmp", "bak",
];

/// Non-blocking indexer policy protecting the NAS (`xpool`), server RAM, and `jo3-gpu` VRAM (T-DOC-01).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrivateDocIndexerPolicy {
    pub max_file_bytes: u64,
    pub max_concurrent_files: usize,
    pub embed_batch_size: usize,
    pub file_timeout_secs: u64,
    pub gpu_vram_yield_threshold_pct: f32,
}

impl Default for PrivateDocIndexerPolicy {
    fn default() -> Self {
        Self {
            max_file_bytes: DEFAULT_MAX_FILE_BYTES,
            max_concurrent_files: DEFAULT_MAX_CONCURRENT_FILES,
            embed_batch_size: 16,
            file_timeout_secs: DEFAULT_FILE_TIMEOUT_SECS,
            gpu_vram_yield_threshold_pct: DEFAULT_GPU_VRAM_YIELD_PCT,
        }
    }
}

impl PrivateDocIndexerPolicy {
    /// Returns `Ok(())` if the file is eligible for indexing, or `Err(reason)` if skipped.
    pub fn check_file_eligible(&self, file_name: &str, size_bytes: u64) -> Result<(), String> {
        let trimmed = file_name.trim();
        if trimmed.is_empty()
            || trimmed.starts_with("~$")
            || trimmed.starts_with('.')
            || trimmed.eq_ignore_ascii_case("thumbs.db")
        {
            return Err("excluded temporary or hidden file".into());
        }
        if size_bytes == 0 {
            return Err("empty file skipped".into());
        }
        if size_bytes > self.max_file_bytes {
            return Err(format!(
                "file size {} exceeds max_file_bytes ({})",
                size_bytes, self.max_file_bytes
            ));
        }
        if let Some((_, ext)) = trimmed.rsplit_once('.') {
            let ext_lc = ext.to_ascii_lowercase();
            if EXCLUDED_EXTENSIONS.contains(&ext_lc.as_str()) {
                return Err(format!("excluded binary/archive extension '.{}'", ext_lc));
            }
        }
        Ok(())
    }

    /// Computes GPU yield backoff in seconds so background indexing never starves interactive chat.
    pub fn gpu_yield_backoff_secs(
        &self,
        gpu_vram_pct: f32,
        interactive_requests_active: bool,
    ) -> u64 {
        if interactive_requests_active {
            return 5;
        }
        if gpu_vram_pct >= self.gpu_vram_yield_threshold_pct {
            return 10;
        }
        0
    }
}

/// Incremental change detection (T-DOC-02): avoids redundant GPU embedding calls when unchanged.
pub fn needs_reindex(
    prev_size: Option<u64>,
    prev_mtime_secs: Option<i64>,
    prev_sha256: Option<&str>,
    cur_size: u64,
    cur_mtime_secs: i64,
    cur_sha256: &str,
) -> bool {
    if prev_size == Some(cur_size) && prev_mtime_secs == Some(cur_mtime_secs) {
        return false;
    }
    prev_sha256 != Some(cur_sha256)
}

/// Normalizes a relative path and rejects path traversal (`..`) or Windows drive/UNC prefixes.
pub fn sanitize_rel_path(raw: &str) -> Result<String, String> {
    let normalized = raw.replace('\\', "/");
    let stripped = normalized.trim().trim_start_matches('/');
    if stripped.is_empty() || stripped.contains(':') {
        return Err("path must be a non-empty relative path without drive prefix".into());
    }
    let mut parts = Vec::new();
    for seg in stripped.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return Err("path traversal '..' is forbidden".into());
        }
        parts.push(seg);
    }
    if parts.is_empty() {
        return Err("empty normalized relative path".into());
    }
    Ok(parts.join("/"))
}

/// Builds a contextual chunk with breadcrumb header without ever exposing raw NAS mount paths.
pub fn build_contextual_chunk(rel_path: &str, page: Option<u32>, chunk_text: &str) -> String {
    let (folder, file) = match rel_path.rsplit_once('/') {
        Some((f, name)) => (f, name),
        None => ("root", rel_path),
    };
    match page {
        Some(p) => format!(
            "[Folder: {} | File: {} | Page: {}]\n{}",
            folder,
            file,
            p,
            chunk_text.trim()
        ),
        None => format!(
            "[Folder: {} | File: {}]\n{}",
            folder,
            file,
            chunk_text.trim()
        ),
    }
}

/// RFC 2104 HMAC-SHA256 using `sha2::Sha256` (no extra crate dependency).
fn hmac_sha256(secret: &[u8], message: &[u8]) -> [u8; 32] {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if secret.len() > BLOCK_SIZE {
        let digest = Sha256::digest(secret);
        key_block[..32].copy_from_slice(&digest);
    } else {
        key_block[..secret.len()].copy_from_slice(secret);
    }

    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(message);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    outer.finalize().into()
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Signs a share token (`<share_id>.<expires_unix>.<hmac_hex>`) for HTTPS sharing (`/s/{token}`).
pub fn sign_share_token(share_id: &str, expires_unix: i64, secret: &[u8]) -> String {
    let payload = format!("{}.{}", share_id, expires_unix);
    let sig = hex::encode(hmac_sha256(secret, payload.as_bytes()));
    format!("{}.{}", payload, sig)
}

/// Verifies a signed share token and returns `(share_id, expires_unix)` if authentic.
pub fn verify_share_token(token: &str, secret: &[u8]) -> Result<(String, i64), String> {
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return Err("malformed share token".into());
    }
    let share_id = parts[0];
    let expires_unix: i64 = parts[1]
        .parse()
        .map_err(|_| "invalid expiration timestamp".to_string())?;
    let expected_sig = hex::encode(hmac_sha256(
        secret,
        format!("{}.{}", share_id, expires_unix).as_bytes(),
    ));
    if !constant_time_eq(parts[2].as_bytes(), expected_sig.as_bytes()) {
        return Err("invalid share token signature".into());
    }
    Ok((share_id.to_string(), expires_unix))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShareAccessError {
    Revoked,
    Expired,
    MaxDownloadsReached,
}

/// Validates share link access constraints (T-DOC-05).
pub fn check_share_access(
    now_unix: i64,
    expires_unix: i64,
    download_count: i32,
    max_downloads: i32,
    revoked: bool,
) -> Result<(), ShareAccessError> {
    if revoked {
        return Err(ShareAccessError::Revoked);
    }
    if now_unix >= expires_unix {
        return Err(ShareAccessError::Expired);
    }
    if download_count >= max_downloads {
        return Err(ShareAccessError::MaxDownloadsReached);
    }
    Ok(())
}

/// Declarative MCP tool specs exposed by `mnemosyne-docs-mcp` for Chat & Agents (T-DOC-04).
pub fn mcp_private_docs_tools() -> Vec<Value> {
    vec![
        json!({
            "name": "search_private_docs",
            "description": "Hybrid Dense+BM25+Reranker search over private indexed xpool documents (confidential, local GPU only).",
            "inputSchema": {
                "type": "object",
                "required": ["query"],
                "properties": {
                    "query": {"type": "string"},
                    "folder_prefix": {"type": "string"},
                    "extension": {"type": "string"},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 20}
                }
            }
        }),
        json!({
            "name": "get_document_excerpt",
            "description": "Fetch a specific page or chunk excerpt from an indexed private document by doc_id.",
            "inputSchema": {
                "type": "object",
                "required": ["doc_id"],
                "properties": {
                    "doc_id": {"type": "string"},
                    "page": {"type": "integer", "minimum": 1}
                }
            }
        }),
        json!({
            "name": "list_indexed_folders",
            "description": "List indexed folder hierarchy from private documents.",
            "inputSchema": {"type": "object", "properties": {}}
        }),
        json!({
            "name": "create_share_link",
            "description": "Create a signed temporary HTTPS share link with TTL and max_downloads for a private document.",
            "inputSchema": {
                "type": "object",
                "required": ["doc_id"],
                "properties": {
                    "doc_id": {"type": "string"},
                    "ttl_hours": {"type": "integer", "minimum": 1, "maximum": 168},
                    "max_downloads": {"type": "integer", "minimum": 1, "maximum": 50}
                }
            }
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_indexer_policy_exclusions_and_gpu_yield() {
        let p = PrivateDocIndexerPolicy::default();
        assert!(p.check_file_eligible("impots_2026.pdf", 250_000).is_ok());
        assert!(p.check_file_eligible("~$draft.docx", 5_000).is_err());
        assert!(p.check_file_eligible("backup.iso", 10_000).is_err());
        assert!(p
            .check_file_eligible("huge.pdf", DEFAULT_MAX_FILE_BYTES + 1)
            .is_err());

        assert_eq!(p.gpu_yield_backoff_secs(45.0, false), 0);
        assert_eq!(p.gpu_yield_backoff_secs(85.0, false), 10);
        assert_eq!(p.gpu_yield_backoff_secs(40.0, true), 5);
    }

    #[test]
    fn test_incremental_change_detection_and_path_sanitization() {
        assert!(!needs_reindex(
            Some(100),
            Some(1700),
            Some("abc"),
            100,
            1700,
            "abc"
        ));
        assert!(!needs_reindex(
            Some(100),
            Some(1600),
            Some("abc"),
            100,
            1700,
            "abc"
        ));
        assert!(needs_reindex(
            Some(100),
            Some(1600),
            Some("abc"),
            120,
            1700,
            "def"
        ));

        assert_eq!(
            sanitize_rel_path(r"Impots\2026\avis.pdf").unwrap(),
            "Impots/2026/avis.pdf"
        );
        assert!(sanitize_rel_path(r"X:\share\Documents\secret.pdf").is_err());
        assert!(sanitize_rel_path("../etc/passwd").is_err());

        let chunk = build_contextual_chunk("Impots/2026/avis.pdf", Some(2), "Montant net");
        assert!(chunk.starts_with("[Folder: Impots/2026 | File: avis.pdf | Page: 2]"));
    }

    #[test]
    fn test_signed_https_share_token_and_access_gates() {
        let secret = b"test-signing-key-section9";
        let token = sign_share_token("sh-001", 2_000_000_000, secret);
        let (sid, exp) = verify_share_token(&token, secret).unwrap();
        assert_eq!(sid, "sh-001");
        assert_eq!(exp, 2_000_000_000);
        assert!(verify_share_token(&token, b"wrong-key").is_err());

        assert!(check_share_access(100, 200, 0, 2, false).is_ok());
        assert!(check_share_access(100, 200, 1, 2, false).is_ok());
        assert_eq!(
            check_share_access(100, 200, 2, 2, false),
            Err(ShareAccessError::MaxDownloadsReached)
        );
        assert_eq!(
            check_share_access(250, 200, 0, 2, false),
            Err(ShareAccessError::Expired)
        );
        assert_eq!(
            check_share_access(100, 200, 0, 2, true),
            Err(ShareAccessError::Revoked)
        );
        assert_eq!(mcp_private_docs_tools().len(), 4);
    }
}
