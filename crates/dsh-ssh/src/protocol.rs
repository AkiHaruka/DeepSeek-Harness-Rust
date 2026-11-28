//! Length-prefixed binary JSON-RPC framing peer for SSH helper channels
//! aligned with `@deepseek-ai/dsh-ssh/protocol`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use dsh_cordis::BoxFuture;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum SshRpcMessage {
    Request {
        id: u64,
        method: String,
        #[serde(default)]
        params: Value,
    },
    Response {
        id: u64,
        ok: bool,
        #[serde(default)]
        result: Value,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<SshRemoteError>,
    },
    Notification {
        method: String,
        #[serde(default)]
        params: Value,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SshRemoteError {
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
}

impl std::fmt::Display for SshRemoteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.code {
            Some(c) => write!(f, "[{c}] {}", self.message),
            None => write!(f, "{}", self.message),
        }
    }
}

impl std::error::Error for SshRemoteError {}

/// Encode one RPC message with a 4-byte big-endian length prefix.
pub fn encode_frame(msg: &SshRpcMessage, max_frame_bytes: usize) -> anyhow::Result<Vec<u8>> {
    let payload = serde_json::to_vec(msg)?;
    if payload.len() > max_frame_bytes {
        anyhow::bail!(
            "ssh frame size {} exceeds maxFrameBytes {}",
            payload.len(),
            max_frame_bytes
        );
    }
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

/// Read one length-prefixed JSON frame from `reader`; returns `Ok(None)` cleanly on EOF at header boundary.
pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_frame_bytes: usize,
) -> anyhow::Result<Option<SshRpcMessage>> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > max_frame_bytes {
        anyhow::bail!("ssh incoming frame length {len} outside 1..={max_frame_bytes}");
    }
    let mut body = vec![0u8; len];
    reader.read_exact(&mut body).await?;
    let msg: SshRpcMessage = serde_json::from_slice(&body)?;
    Ok(Some(msg))
}

pub type RpcRequestHandler =
    Arc<dyn Fn(String, Value) -> BoxFuture<'static, Result<Value, SshRemoteError>> + Send + Sync>;

type PendingMap = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, SshRemoteError>>>>>;

/// Full-duplex multiplexed RPC peer over any `AsyncRead + AsyncWrite` byte stream.
pub struct SshRpcPeer {
    next_id: AtomicU64,
    outbound: mpsc::Sender<Vec<u8>>,
    pending: PendingMap,
    max_frame_bytes: usize,
    max_pending: usize,
}

impl SshRpcPeer {
    pub fn spawn<R, W>(
        mut reader: R,
        mut writer: W,
        max_frame_bytes: usize,
        max_pending: usize,
        handler: RpcRequestHandler,
    ) -> Arc<Self>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(max_pending.saturating_mul(2).max(16));
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));

        let peer = Arc::new(Self {
            next_id: AtomicU64::new(1),
            outbound: tx.clone(),
            pending: Arc::clone(&pending),
            max_frame_bytes,
            max_pending: max_pending.max(1),
        });

        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                if writer.write_all(&frame).await.is_err() || writer.flush().await.is_err() {
                    break;
                }
            }
        });

        let pending_reader = Arc::clone(&pending);
        let tx_resp = tx;
        tokio::spawn(async move {
            loop {
                match read_frame(&mut reader, max_frame_bytes).await {
                    Ok(Some(SshRpcMessage::Response {
                        id,
                        ok,
                        result,
                        error,
                    })) => {
                        if let Some(waiter) = pending_reader.lock().remove(&id) {
                            let res = if ok {
                                Ok(result)
                            } else {
                                Err(error.unwrap_or_else(|| SshRemoteError {
                                    message: "remote RPC failed".into(),
                                    code: Some("REMOTE_ERROR".into()),
                                }))
                            };
                            let _ = waiter.send(res);
                        }
                    }
                    Ok(Some(SshRpcMessage::Request { id, method, params })) => {
                        let h = Arc::clone(&handler);
                        let tx_r = tx_resp.clone();
                        tokio::spawn(async move {
                            let msg = match h(method, params).await {
                                Ok(result) => SshRpcMessage::Response {
                                    id,
                                    ok: true,
                                    result,
                                    error: None,
                                },
                                Err(err) => SshRpcMessage::Response {
                                    id,
                                    ok: false,
                                    result: Value::Null,
                                    error: Some(err),
                                },
                            };
                            if let Ok(bytes) = encode_frame(&msg, max_frame_bytes) {
                                let _ = tx_r.send(bytes).await;
                            }
                        });
                    }
                    Ok(Some(SshRpcMessage::Notification { .. })) => {}
                    Ok(None) | Err(_) => {
                        let waiters: Vec<_> = pending_reader.lock().drain().map(|(_, v)| v).collect();
                        for w in waiters {
                            let _ = w.send(Err(SshRemoteError {
                                message: "SSH RPC peer disconnected".into(),
                                code: Some("TRANSPORT_CLOSED".into()),
                            }));
                        }
                        break;
                    }
                }
            }
        });

        peer
    }

    pub async fn request(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> anyhow::Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut guard = self.pending.lock();
            if guard.len() >= self.max_pending && method != "heartbeat" {
                anyhow::bail!("ssh: pending RPC limit ({}) reached", self.max_pending);
            }
            guard.insert(id, tx);
        }

        let msg = SshRpcMessage::Request {
            id,
            method: method.to_string(),
            params,
        };
        let bytes = encode_frame(&msg, self.max_frame_bytes)?;
        if self.outbound.send(bytes).await.is_err() {
            self.pending.lock().remove(&id);
            anyhow::bail!("ssh: outbound writer closed");
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(v))) => Ok(v),
            Ok(Ok(Err(remote_err))) => Err(remote_err.into()),
            Ok(Err(_)) => anyhow::bail!("ssh: RPC response channel dropped"),
            Err(_) => {
                self.pending.lock().remove(&id);
                anyhow::bail!("ssh: request {method:?} timed out after {:?}", timeout);
            }
        }
    }

    pub async fn notify(&self, method: &str, params: Value) -> anyhow::Result<()> {
        let msg = SshRpcMessage::Notification {
            method: method.to_string(),
            params,
        };
        let bytes = encode_frame(&msg, self.max_frame_bytes)?;
        self.outbound
            .send(bytes)
            .await
            .map_err(|_| anyhow::anyhow!("ssh: outbound writer closed"))?;
        Ok(())
    }

    pub fn close_all(&self) {
        let waiters: Vec<_> = self.pending.lock().drain().map(|(_, v)| v).collect();
        for w in waiters {
            let _ = w.send(Err(SshRemoteError {
                message: json!("SSH RPC peer closed").as_str().unwrap().to_string(),
                code: Some("CLOSED".into()),
            }));
        }
    }
}
