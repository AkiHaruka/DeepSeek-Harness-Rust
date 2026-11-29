//! DeepSeek Files API client and wire contracts.

use std::time::{SystemTime, UNIX_EPOCH};

use reqwest::{Client, Method, Response};
use serde_json::Value;

use crate::{HARNESS_USER_AGENT, messages_api_root};

pub const MIN_FILE_EXPIRY_SECONDS: u64 = 3_600;
pub const MAX_FILE_EXPIRY_SECONDS: u64 = 2_592_000;
pub const MAX_FILE_UPLOAD_BYTES: usize = 128 * 1024 * 1024;
pub const MAX_STORED_FILE_COUNT: usize = 10_000;
pub const MAX_STORED_FILE_BYTES: u64 = 25 * 1024 * 1024 * 1024;
pub const MESSAGES_FILES_BETA: &str = "files-api-2025-04-14";

#[derive(Debug, Clone)]
pub struct DeepSeekFilesError {
    pub message: String,
    pub code: String,
    pub status: Option<u16>,
    pub detail: String,
    pub retry_after_ms: Option<u64>,
}

impl DeepSeekFilesError {
    pub fn new(message: impl Into<String>, code: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: code.into(),
            status: None,
            detail: String::new(),
            retry_after_ms: None,
        }
    }

    pub fn invalid(operation: &str) -> Self {
        Self::new(
            format!("DeepSeek Files API returned an invalid {operation} response."),
            "INVALID_RESPONSE",
        )
    }

    pub fn into_llm(self) -> dsh_llm::LlmError {
        let mut error = dsh_llm::LlmError::new(self.message, self.code);
        error.status = self.status;
        error.provider_retry_after_ms = self.retry_after_ms;
        error
    }
}

impl std::fmt::Display for DeepSeekFilesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}

impl std::error::Error for DeepSeekFilesError {}

#[derive(Debug, Clone)]
pub struct DeepSeekFileObject {
    pub id: String,
    pub bytes: u64,
    pub created_at: u64,
    pub filename: String,
}

#[derive(Debug, Clone)]
pub struct DeepSeekFilePage {
    pub data: Vec<DeepSeekFileObject>,
    pub first_id: Option<String>,
    pub last_id: Option<String>,
    pub has_more: bool,
}

#[derive(Debug, Clone)]
pub struct FileConnection {
    pub base_url: String,
    pub headers: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
pub struct UploadedFile {
    pub file: DeepSeekFileObject,
    pub expires_at: u64,
}

pub struct DeepSeekFilesClient {
    base_url: String,
    headers: Vec<(String, String)>,
    client: Client,
}

impl DeepSeekFilesClient {
    pub fn new(connection: FileConnection, client: Client) -> Self {
        Self {
            base_url: messages_api_root(&connection.base_url),
            headers: connection.headers,
            client,
        }
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Vec<u8>>,
        content_type: Option<&str>,
    ) -> Result<Response, DeepSeekFilesError> {
        let url = format!("{}{path}", self.base_url);
        let mut request = self
            .client
            .request(method, &url)
            .header("user-agent", HARNESS_USER_AGENT)
            .header("anthropic-version", "2023-06-01")
            .header("anthropic-beta", MESSAGES_FILES_BETA);
        for (name, value) in &self.headers {
            request = request.header(name, value);
        }
        if let Some(content_type) = content_type {
            request = request.header("content-type", content_type);
        }
        if let Some(body) = body {
            request = request.body(body);
        }
        let response = request.send().await.map_err(|error| {
            DeepSeekFilesError::new(
                format!("DeepSeek Files API request to {url} failed"),
                "TRANSPORT",
            )
            .with_detail(error.to_string())
        })?;
        if response.status().is_success() {
            return Ok(response);
        }
        let status = response.status().as_u16();
        let retry_after_ms = response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .and_then(parse_retry_after);
        let parsed = response.json::<Value>().await.ok();
        let (message, detail) = provider_error_detail(parsed.as_ref());
        let mut error = DeepSeekFilesError::new(
            message.unwrap_or_else(|| format!("DeepSeek Files API error (HTTP {status})")),
            if matches!(status, 401 | 403) {
                "AUTH"
            } else if status == 429 {
                "RATE_LIMIT"
            } else if status >= 500 {
                "SERVER"
            } else {
                "FILES_API"
            },
        )
        .with_detail(detail);
        error.status = Some(status);
        error.retry_after_ms = retry_after_ms;
        Err(error)
    }

    pub async fn upload(
        &self,
        data: &[u8],
        media_type: &str,
        filename: &str,
        expires_after_seconds: u64,
    ) -> Result<UploadedFile, DeepSeekFilesError> {
        if data.len() > MAX_FILE_UPLOAD_BYTES {
            return Err(DeepSeekFilesError::new(
                "DeepSeek Files API upload exceeds 128 MiB.",
                "INVALID_REQUEST",
            ));
        }
        if !(MIN_FILE_EXPIRY_SECONDS..=MAX_FILE_EXPIRY_SECONDS).contains(&expires_after_seconds) {
            return Err(DeepSeekFilesError::new(
                "DeepSeek file expiry must be between 3600 and 2592000 seconds.",
                "INVALID_REQUEST",
            ));
        }
        let boundary = format!("----dsh-{}", uuid_v4());
        let body = multipart_upload(&boundary, data, media_type, filename, expires_after_seconds);
        let response = self
            .request(
                Method::POST,
                "/files",
                Some(body),
                Some(&format!("multipart/form-data; boundary={boundary}")),
            )
            .await?;
        let file = parse_file_object(response_json(response, "upload").await?, "upload")?;
        Ok(UploadedFile {
            expires_at: file.created_at.saturating_add(expires_after_seconds),
            file,
        })
    }

    pub async fn list(
        &self,
        after: Option<&str>,
        limit: Option<u64>,
    ) -> Result<DeepSeekFilePage, DeepSeekFilesError> {
        let mut query = Vec::new();
        if let Some(after) = after {
            query.push(format!("after_id={}", encode_component(after)));
        }
        if let Some(limit) = limit {
            query.push(format!("limit={limit}"));
        }
        let path = if query.is_empty() {
            "/files".to_string()
        } else {
            format!("/files?{}", query.join("&"))
        };
        let value =
            response_json(self.request(Method::GET, &path, None, None).await?, "list").await?;
        parse_page(value)
    }

    pub async fn retrieve(&self, file_id: &str) -> Result<DeepSeekFileObject, DeepSeekFilesError> {
        let path = format!("/files/{}", encode_component(file_id));
        let value = response_json(
            self.request(Method::GET, &path, None, None).await?,
            "retrieve",
        )
        .await?;
        parse_file_object(value, "retrieve")
    }

    pub async fn delete(&self, file_id: &str) -> Result<(), DeepSeekFilesError> {
        let path = format!("/files/{}", encode_component(file_id));
        let value = response_json(
            self.request(Method::DELETE, &path, None, None).await?,
            "delete",
        )
        .await?;
        let object = value
            .as_object()
            .ok_or_else(|| DeepSeekFilesError::invalid("delete"))?;
        if object.get("id").and_then(Value::as_str) != Some(file_id)
            || object.get("type").and_then(Value::as_str) != Some("file_deleted")
        {
            return Err(DeepSeekFilesError::invalid("delete"));
        }
        Ok(())
    }
}

impl DeepSeekFilesError {
    fn with_detail(mut self, detail: String) -> Self {
        self.detail = detail;
        self
    }
}

async fn response_json(response: Response, operation: &str) -> Result<Value, DeepSeekFilesError> {
    let status = response.status().as_u16();
    response.json::<Value>().await.map_err(|_| {
        let mut error = DeepSeekFilesError::new(
            format!("DeepSeek Files API returned invalid JSON for {operation} (HTTP {status})."),
            "INVALID_RESPONSE",
        );
        error.status = Some(status);
        error
    })
}

fn parse_file_object(
    value: Value,
    operation: &str,
) -> Result<DeepSeekFileObject, DeepSeekFilesError> {
    let object = value
        .as_object()
        .ok_or_else(|| DeepSeekFilesError::invalid(operation))?;
    let id = object
        .get("id")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| DeepSeekFilesError::invalid(operation))?;
    if object.get("type").and_then(Value::as_str) != Some("file") {
        return Err(DeepSeekFilesError::invalid(operation));
    }
    let mime = object
        .get("mime_type")
        .and_then(Value::as_str)
        .ok_or_else(|| DeepSeekFilesError::invalid(operation))?;
    let _ = mime;
    let bytes = object
        .get("size_bytes")
        .and_then(Value::as_u64)
        .ok_or_else(|| DeepSeekFilesError::invalid(operation))?;
    let created_at = object
        .get("created_at")
        .and_then(Value::as_str)
        .and_then(parse_timestamp)
        .ok_or_else(|| DeepSeekFilesError::invalid(operation))?;
    let filename = object
        .get("filename")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| DeepSeekFilesError::invalid(operation))?;
    Ok(DeepSeekFileObject {
        id: id.to_string(),
        bytes,
        created_at,
        filename: filename.to_string(),
    })
}

fn parse_page(value: Value) -> Result<DeepSeekFilePage, DeepSeekFilesError> {
    let object = value
        .as_object()
        .ok_or_else(|| DeepSeekFilesError::invalid("list"))?;
    let data = object
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| DeepSeekFilesError::invalid("list"))?;
    let has_more = object
        .get("has_more")
        .and_then(Value::as_bool)
        .ok_or_else(|| DeepSeekFilesError::invalid("list"))?;
    let first_id = optional_string(object.get("first_id"))?;
    let last_id = optional_string(object.get("last_id"))?;
    Ok(DeepSeekFilePage {
        data: data
            .iter()
            .cloned()
            .map(|value| parse_file_object(value, "list"))
            .collect::<Result<_, _>>()?,
        first_id,
        last_id,
        has_more,
    })
}

fn optional_string(value: Option<&Value>) -> Result<Option<String>, DeepSeekFilesError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(DeepSeekFilesError::invalid("list")),
    }
}

fn provider_error_detail(value: Option<&Value>) -> (Option<String>, String) {
    let Some(error) = value
        .and_then(|value| value.get("error"))
        .and_then(Value::as_object)
    else {
        return (None, String::new());
    };
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .map(str::to_string);
    let detail = [error.get("code"), error.get("type"), error.get("message")]
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>()
        .join(" ");
    (message, detail)
}

pub fn is_files_quota_error(error: &DeepSeekFilesError) -> bool {
    let detail = error.detail.to_ascii_lowercase();
    [
        "quota",
        "storage",
        "stored files",
        "file count",
        "too many files",
    ]
    .iter()
    .any(|needle| detail.contains(needle))
}

fn multipart_upload(
    boundary: &str,
    data: &[u8],
    media_type: &str,
    filename: &str,
    expires_after_seconds: u64,
) -> Vec<u8> {
    let filename = filename
        .replace('"', "%22")
        .replace('\r', "%0D")
        .replace('\n', "%0A");
    let head = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"expires_after[anchor]\"\r\n\r\ncreated_at\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"expires_after[seconds]\"\r\n\r\n{expires_after_seconds}\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\nContent-Type: {media_type}\r\n\r\n"
    );
    let tail = format!("\r\n--{boundary}--\r\n");
    let mut body = Vec::with_capacity(head.len() + data.len() + tail.len());
    body.extend_from_slice(head.as_bytes());
    body.extend_from_slice(data);
    body.extend_from_slice(tail.as_bytes());
    body
}

fn parse_timestamp(value: &str) -> Option<u64> {
    let seconds = crate::transport::parse_rfc1123_date(value)?;
    Some(seconds)
}

fn parse_retry_after(value: &str) -> Option<u64> {
    value
        .trim()
        .parse::<u64>()
        .ok()
        .map(|seconds| seconds.saturating_mul(1_000))
        .or_else(|| {
            crate::transport::parse_rfc1123_date(value).map(|seconds| {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                seconds.saturating_sub(now).saturating_mul(1_000)
            })
        })
}

fn encode_component(value: &str) -> String {
    let mut output = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            output.push(byte as char);
        } else {
            output.push_str(&format!("%{byte:02X}"));
        }
    }
    output
}

fn uuid_v4() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{now:x}-{:x}", COUNTER.fetch_add(1, Ordering::Relaxed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_file_and_page_contracts() {
        let file = parse_file_object(
            serde_json::json!({
                "id": "file-1", "type": "file", "mime_type": "image/png",
                "size_bytes": 12, "created_at": "Thu, 01 Jan 1970 00:00:00 GMT",
                "filename": "dsh-image.png"
            }),
            "upload",
        )
        .unwrap();
        assert_eq!(file.id, "file-1");
        assert_eq!(file.created_at, 0);
        let page = parse_page(serde_json::json!({
            "data": [], "first_id": null, "last_id": null, "has_more": false
        }))
        .unwrap();
        assert!(page.first_id.is_none());
        assert!(!page.has_more);
    }

    #[tokio::test]
    async fn client_lists_retrieves_and_deletes_files() {
        use axum::routing::{delete, get};
        use axum::{Json, Router};
        use tokio::net::TcpListener;

        let file = serde_json::json!({
            "id": "file-1", "type": "file", "mime_type": "image/png",
            "size_bytes": 12, "created_at": "Thu, 01 Jan 1970 00:00:00 GMT",
            "filename": "dsh-image.png"
        });
        let app = Router::new()
            .route("/v1/files", get(|| async {
                Json(serde_json::json!({ "data": [], "first_id": null, "last_id": null, "has_more": false }))
            }))
            .route("/v1/files/file-1", get({
                let file = file.clone();
                move || async move { Json(file) }
            }))
            .route("/v1/files/file-1", delete(|| async {
                Json(serde_json::json!({ "id": "file-1", "type": "file_deleted" }))
            }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let client = DeepSeekFilesClient::new(
            FileConnection {
                base_url: format!("http://{addr}"),
                headers: vec![],
            },
            reqwest::Client::new(),
        );
        assert!(
            !client
                .list(Some("cursor"), Some(10))
                .await
                .unwrap()
                .has_more
        );
        assert_eq!(client.retrieve("file-1").await.unwrap().id, "file-1");
        client.delete("file-1").await.unwrap();
    }

    #[test]
    fn multipart_matches_upstream_wire_shape() {
        let body = multipart_upload("BOUNDARY", b"abc", "image/png", "a\"b\r\nc.png", 3600);
        let text = String::from_utf8(body).unwrap();
        assert!(text.starts_with(
            "--BOUNDARY\r\nContent-Disposition: form-data; name=\"expires_after[anchor]\""
        ));
        assert!(text.contains("filename=\"a%22b%0D%0Ac.png\""));
        assert!(text.ends_with("\r\n--BOUNDARY--\r\n"));
    }
}
