use crate::AppState;
use axum::{
    extract::{Query, State},
    http::{header, StatusCode},
    response::IntoResponse,
    Json,
};
use serde::Deserialize;
use std::path::{Component, Path, PathBuf};
use tracing::{error, info, warn};

#[derive(Deserialize)]
pub struct FileRequest {
    path: String,
}

const RELATIVE_SUBROOTS: &[&str] = &["", "share/share/Documents", "share/Documents"];

/// Resolve `raw_path` against configured `nfs_paths`, preventing path traversal
/// and symlink escapes outside the allowed NFS roots.
pub(crate) fn resolve_allowed_file_path(
    nfs_paths: &[String],
    raw_path: &str,
) -> Result<PathBuf, StatusCode> {
    if raw_path.is_empty() || raw_path.contains('\0') {
        return Err(StatusCode::FORBIDDEN);
    }

    let req_path = Path::new(raw_path);
    let mut normalized = PathBuf::new();
    for comp in req_path.components() {
        match comp {
            Component::ParentDir => return Err(StatusCode::FORBIDDEN),
            Component::CurDir => {}
            other => normalized.push(other.as_os_str()),
        }
    }

    if normalized.as_os_str().is_empty() {
        return Err(StatusCode::FORBIDDEN);
    }

    if normalized.is_absolute() {
        let matched_root = nfs_paths
            .iter()
            .map(Path::new)
            .find(|root| normalized.starts_with(root))
            .ok_or(StatusCode::FORBIDDEN)?;

        let canon_root = std::fs::canonicalize(matched_root).map_err(|_| StatusCode::NOT_FOUND)?;
        let canon_file = std::fs::canonicalize(&normalized).map_err(|_| StatusCode::NOT_FOUND)?;
        if !canon_file.starts_with(&canon_root) {
            return Err(StatusCode::FORBIDDEN);
        }
        return Ok(canon_file);
    }

    if nfs_paths.is_empty() {
        return Err(StatusCode::FORBIDDEN);
    }

    for root in nfs_paths {
        let root_path = Path::new(root);
        let Ok(canon_root) = std::fs::canonicalize(root_path) else {
            continue;
        };

        for sub in RELATIVE_SUBROOTS {
            let candidate = if sub.is_empty() {
                root_path.join(&normalized)
            } else {
                root_path.join(sub).join(&normalized)
            };

            if let Ok(canon_file) = std::fs::canonicalize(&candidate) {
                if !canon_file.starts_with(&canon_root) {
                    return Err(StatusCode::FORBIDDEN);
                }
                if canon_file.is_file() {
                    return Ok(canon_file);
                }
            }
        }
    }

    Err(StatusCode::NOT_FOUND)
}

pub async fn get_file_handler(
    State(state): State<AppState>,
    Query(params): Query<FileRequest>,
) -> impl IntoResponse {
    let resolved = match resolve_allowed_file_path(&state.nfs_paths, &params.path) {
        Ok(p) => p,
        Err(StatusCode::FORBIDDEN) => {
            warn!("File access denied: {}", params.path);
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({"error": "Access denied"})),
            )
                .into_response();
        }
        Err(_) => {
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": "File not found"})),
            )
                .into_response();
        }
    };

    match tokio::fs::read(&resolved).await {
        Ok(data) => {
            let mime = mime_for_path(&resolved);
            let headers = [(header::CONTENT_TYPE, mime)];
            (headers, data).into_response()
        }
        Err(e) => {
            error!("File read error {}: {}", params.path, e);
            (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": "File not found"})),
            )
                .into_response()
        }
    }
}

pub async fn get_document_by_path_handler(
    State(state): State<AppState>,
    Query(params): Query<FileRequest>,
) -> impl IntoResponse {
    match state.pipeline_repo.get_run_by_file_path(&params.path).await {
        Ok(Some(run)) => {
            info!("Document info retrieved: {}", params.path);
            Json(run).into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "Document not found"})),
        )
            .into_response(),
        Err(e) => {
            error!("Failed to get document for {}: {}", params.path, e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": e.to_string()})),
            )
                .into_response()
        }
    }
}

fn mime_for_path(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()) {
        Some("pdf") => "application/pdf",
        Some("png") => "image/png",
        Some("jpg") | Some("jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("svg") => "image/svg+xml",
        Some("md") => "text/markdown; charset=utf-8",
        Some("txt") | Some("log") => "text/plain; charset=utf-8",
        Some("html") | Some("htm") => "text/html; charset=utf-8",
        Some("json") => "application/json",
        Some("csv") => "text/csv; charset=utf-8",
        Some("yaml") | Some("yml") => "application/x-yaml",
        Some("xml") => "application/xml",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn resolves_relative_and_xpool_subroot_paths_safely() {
        let base = std::env::temp_dir().join(format!(
            "mnemosyne_file_handler_test_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base);
        let direct_file = base.join("direct.md");
        let nested_dir = base.join("share/share/Documents/01_Clients/CMA-CGM");
        fs::create_dir_all(&nested_dir).unwrap();
        fs::write(&direct_file, b"hello").unwrap();
        let nested_file = nested_dir.join("Action.md");
        fs::write(&nested_file, b"cma").unwrap();

        let roots = vec![base.to_string_lossy().to_string()];

        // 1. Direct relative file
        let resolved_direct = resolve_allowed_file_path(&roots, "direct.md").unwrap();
        assert_eq!(resolved_direct, fs::canonicalize(&direct_file).unwrap());

        // 2. Nested xpool Documents relative file
        let resolved_nested =
            resolve_allowed_file_path(&roots, "01_Clients/CMA-CGM/Action.md").unwrap();
        assert_eq!(resolved_nested, fs::canonicalize(&nested_file).unwrap());

        // 3. Absolute file inside root
        let resolved_abs =
            resolve_allowed_file_path(&roots, &direct_file.to_string_lossy()).unwrap();
        assert_eq!(resolved_abs, fs::canonicalize(&direct_file).unwrap());

        // 4. Path traversal rejected
        assert_eq!(
            resolve_allowed_file_path(&roots, "../etc/passwd").unwrap_err(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            resolve_allowed_file_path(&roots, "01_Clients/../../etc/passwd").unwrap_err(),
            StatusCode::FORBIDDEN
        );

        // 5. Missing relative file -> NOT_FOUND
        assert_eq!(
            resolve_allowed_file_path(&roots, "01_Clients/nonexistent.md").unwrap_err(),
            StatusCode::NOT_FOUND
        );

        let _ = fs::remove_dir_all(&base);
    }
}
