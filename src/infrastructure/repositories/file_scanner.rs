use crate::domain::entities::{Document, DocumentMetadata};
use crate::domain::ports::FileScanner;
use anyhow::Result;
use async_trait::async_trait;
use sha2::{Digest, Sha256};
use std::fs;
use std::time::UNIX_EPOCH;
use walkdir::WalkDir;

pub struct LocalFileScanner {
    pvc_name: String,
}

impl LocalFileScanner {
    pub fn new(pvc_name: String) -> Self {
        Self { pvc_name }
    }
}

#[async_trait]
impl FileScanner for LocalFileScanner {
    async fn scan_directory(&self, path: &str) -> Result<Vec<String>> {
        let path_str = path.to_string();
        tokio::task::spawn_blocking(move || {
            let mut files = Vec::new();
            let walker = WalkDir::new(&path_str).into_iter().filter_entry(|e| {
                let name = e.file_name().to_string_lossy().to_lowercase();
                if e.depth() == 1
                    && [
                        "photos",
                        "backup photo",
                        "photoprism",
                        "3d",
                        "videos de familles",
                        "dcim2",
                        "apps",
                    ]
                    .contains(&name.as_str())
                {
                    return false;
                }
                ![
                    "node_modules",
                    "vendor",
                    "target",
                    ".git",
                    ".cache",
                    "bundle",
                    "tmp",
                    "temp",
                    "dist",
                    ".github",
                    "07_development",
                    "git",
                    ".terraform",
                    "gems",
                    "lib",
                    "bin",
                    "obj",
                    "build",
                    "deps",
                    "packages",
                    "add-ons",
                    "licenses",
                    "test",
                    "tests",
                    ".obsidian",
                    "08_media",
                    "captures",
                    ".venv",
                    "__pycache__",
                ]
                .contains(&name.as_str())
            });

            for entry in walker.filter_map(|e| e.ok()) {
                if entry.file_type().is_file() {
                    if let Some(ext) = entry.path().extension() {
                        let ext_str = ext.to_string_lossy().to_lowercase();
                        if ["pdf", "md", "txt", "log", "csv", "json", "yaml", "yml"]
                            .contains(&ext_str.as_str())
                        {
                            files.push(entry.path().to_string_lossy().to_string());
                        }
                    }
                }
            }
            Ok(files)
        })
        .await?
    }

    async fn load_document(&self, file_path: &str) -> Result<Document> {
        let path = std::path::Path::new(file_path);

        // 1. Calculate Hash & Read Bytes
        let file_bytes = fs::read(file_path)?;
        let mut hasher = Sha256::new();
        hasher.update(&file_bytes);
        let file_hash = hex::encode(hasher.finalize());

        // 2. Load Content
        let is_pdf = path
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e.eq_ignore_ascii_case("pdf"))
            .unwrap_or(false);
        let content = if is_pdf {
            extract_pdf_text(file_path, &file_bytes).await
        } else {
            String::from_utf8_lossy(&file_bytes).to_string()
        };

        // 3. Metadata extraction
        let metadata = fs::metadata(file_path)?;
        let last_modified = metadata.modified()?.duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let creation_date = metadata
            .created()
            .unwrap_or(metadata.modified()?)
            .duration_since(UNIX_EPOCH)?
            .as_secs() as i64;

        // 4. Folder Tags (Hierarchical location)
        let folder_tags: Vec<String> = path
            .parent()
            .map(|p| {
                p.components()
                    .map(|c| c.as_os_str().to_string_lossy().to_string())
                    .filter(|s| !s.is_empty() && s != "/" && s != ".")
                    .collect()
            })
            .unwrap_or_default();

        Ok(Document {
            content,
            metadata: DocumentMetadata {
                source_path: file_path.to_string(),
                file_name: path
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .to_string(),
                pvc_name: self.pvc_name.clone(),
                file_size: metadata.len(),
                last_modified,
                creation_date,
                file_hash,
                folder_tags,
                inferred_tags: None,
                document_summary: None,
                detected_entities: None,
            },
        })
    }
}

async fn extract_pdf_text(file_path: &str, file_bytes: &[u8]) -> String {
    let fp = file_path.to_string();
    let handle = tokio::task::spawn_blocking(move || -> Result<String, pdf_oxide::Error> {
        let doc = pdf_oxide::PdfDocument::open(&fp)?;
        let mut full_text = String::new();
        for i in 0..doc.page_count()? {
            if let Ok(page_text) = doc.extract_text(i) {
                full_text.push_str(&page_text);
                full_text.push('\n');
            }
        }
        Ok(full_text)
    });

    let fallback_reason =
        match tokio::time::timeout(std::time::Duration::from_secs(30), handle).await {
            Ok(Ok(Ok(text))) if !text.trim().is_empty() => return text,
            Ok(Ok(Ok(_))) => {
                tracing::info!(
                    "pdf_oxide returned empty text for {}, attempting Docling OCR fallback",
                    file_path
                );
                "empty"
            }
            Ok(Ok(Err(e))) => {
                tracing::warn!(
                    "Failed to extract PDF {} via pdf_oxide ({}), attempting Docling OCR fallback",
                    file_path,
                    e
                );
                "error"
            }
            Ok(Err(e)) => {
                tracing::error!("Blocking task panicked for {}: {}", file_path, e);
                "panic"
            }
            Err(_) => {
                tracing::warn!(
                    "PDF extraction timed out for {}, attempting Docling OCR fallback",
                    file_path
                );
                "timeout"
            }
        };

    if let Ok(docling_url) = std::env::var("DOCLING_URL") {
        let trimmed_url = docling_url.trim().trim_end_matches('/');
        if !trimmed_url.is_empty() {
            match extract_pdf_via_docling(trimmed_url, file_path, file_bytes).await {
                Ok(ocr_text) if !ocr_text.trim().is_empty() => {
                    tracing::info!(
                        "Docling OCR succeeded for {} ({} chars)",
                        file_path,
                        ocr_text.len()
                    );
                    return ocr_text;
                }
                Ok(_) => {
                    tracing::warn!("Docling OCR returned empty text for {}", file_path);
                }
                Err(e) => {
                    tracing::warn!("Docling OCR fallback failed for {}: {}", file_path, e);
                }
            }
        }
    }

    match fallback_reason {
        "empty" => format!(
            "[OCR PENDING] Empty or image-based PDF detected: {}",
            file_path
        ),
        "timeout" => format!("[TIMEOUT] PDF extraction too slow: {}", file_path),
        "panic" => format!("[ERROR] PDF extraction panicked: {}", file_path),
        _ => format!("[ERROR] PDF extraction failed: {}", file_path),
    }
}

#[derive(serde::Deserialize)]
struct DoclingConvertResponse {
    document: Option<DoclingDocument>,
}

#[derive(serde::Deserialize)]
struct DoclingDocument {
    md_content: Option<String>,
    text_content: Option<String>,
}

fn parse_docling_response(body: &str) -> Option<String> {
    let parsed: DoclingConvertResponse = serde_json::from_str(body).ok()?;
    let doc = parsed.document?;
    if let Some(md) = doc.md_content {
        if !md.trim().is_empty() {
            return Some(md);
        }
    }
    if let Some(text) = doc.text_content {
        if !text.trim().is_empty() {
            return Some(text);
        }
    }
    None
}

async fn extract_pdf_via_docling(
    docling_url: &str,
    file_path: &str,
    file_bytes: &[u8],
) -> Result<String> {
    let timeout_secs: u64 = std::env::var("DOCLING_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(180);

    let file_name = std::path::Path::new(file_path)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("document.pdf")
        .to_string();

    let part = reqwest::multipart::Part::bytes(file_bytes.to_vec())
        .file_name(file_name)
        .mime_str("application/pdf")?;

    let form = reqwest::multipart::Form::new()
        .part("files", part)
        .text("to_formats", "md")
        .text("do_ocr", "true");

    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(timeout_secs))
        .build()?;

    let endpoint = format!("{}/v1/convert/file", docling_url);
    let response = client.post(&endpoint).multipart(form).send().await?;

    if !response.status().is_success() {
        let status = response.status();
        let err_body = response.text().await.unwrap_or_default();
        anyhow::bail!("Docling HTTP {}: {}", status, err_body);
    }

    let body = response.text().await?;
    Ok(parse_docling_response(&body).unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_docling_response_prefers_md_content() {
        let json = r###"{"status":"success","document":{"md_content":"## Hello\nOCR text","text_content":"fallback"}}"###;
        assert_eq!(
            parse_docling_response(json).as_deref(),
            Some("## Hello\nOCR text")
        );
    }

    #[test]
    fn parse_docling_response_falls_back_to_text_content() {
        let json = r#"{"status":"success","document":{"md_content":"   ","text_content":"Plain OCR text"}}"#;
        assert_eq!(
            parse_docling_response(json).as_deref(),
            Some("Plain OCR text")
        );
    }

    #[test]
    fn parse_docling_response_returns_none_when_empty() {
        let json = r#"{"status":"success","document":{"md_content":"","text_content":"  \n "}}"#;
        assert!(parse_docling_response(json).is_none());
    }
}
