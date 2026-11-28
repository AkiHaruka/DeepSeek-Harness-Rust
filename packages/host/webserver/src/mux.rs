use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::rpc::{RpcFailure, TypertGatewayService};

const OUTBOX_CAPACITY: usize = 256;
const MAX_MISSED_HEARTBEATS: usize = 2;

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum ClientMuxFrame {
    Open {
        #[serde(rename = "streamId")]
        stream_id: String,
        endpoint: String,
        #[serde(default)]
        payload: Value,
    },
    Item {
        #[serde(rename = "streamId")]
        #[allow(dead_code)]
        stream_id: String,
        #[serde(default)]
        #[allow(dead_code)]
        value: Value,
    },
    End {
        #[serde(rename = "streamId")]
        stream_id: String,
    },
    Cancel {
        #[serde(rename = "streamId")]
        stream_id: String,
    },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum ServerMuxFrame {
    Item {
        #[serde(rename = "streamId")]
        stream_id: String,
        value: Value,
    },
    Error {
        #[serde(rename = "streamId")]
        stream_id: String,
        error: RpcFailure,
    },
    End {
        #[serde(rename = "streamId")]
        stream_id: String,
    },
}

pub async fn handle_mux_socket(
    socket: WebSocket,
    gateway: Arc<TypertGatewayService>,
    heartbeat_ms: u64,
) {
    handle_mux_socket_for_principal(
        socket,
        gateway,
        heartbeat_ms,
        crate::remote_access::PeerPrincipal::Owner,
    )
    .await;
}

pub async fn handle_mux_socket_for_principal(
    socket: WebSocket,
    gateway: Arc<TypertGatewayService>,
    heartbeat_ms: u64,
    principal: crate::remote_access::PeerPrincipal,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(OUTBOX_CAPACITY);
    let active_streams: Arc<Mutex<HashMap<String, CancellationToken>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let conn_cancel = CancellationToken::new();
    let missed_heartbeats = Arc::new(AtomicUsize::new(0));

    let writer_cancel = conn_cancel.clone();
    let writer_missed = Arc::clone(&missed_heartbeats);
    let writer_task = tokio::spawn(async move {
        let mut ping_interval = tokio::time::interval(Duration::from_millis(heartbeat_ms.max(500)));
        ping_interval.tick().await;
        loop {
            tokio::select! {
                _ = writer_cancel.cancelled() => break,
                _ = ping_interval.tick() => {
                    let prev = writer_missed.fetch_add(1, Ordering::Relaxed);
                    if prev >= MAX_MISSED_HEARTBEATS {
                        let _ = ws_tx.send(Message::Close(Some(CloseFrame {
                            code: 1001,
                            reason: "heartbeat timeout".into(),
                        }))).await;
                        writer_cancel.cancel();
                        break;
                    }
                    if ws_tx.send(Message::Ping(Vec::new().into())).await.is_err() {
                        writer_cancel.cancel();
                        break;
                    }
                }
                msg = out_rx.recv() => {
                    match msg {
                        Some(m) => {
                            if ws_tx.send(m).await.is_err() {
                                writer_cancel.cancel();
                                break;
                            }
                        }
                        None => break,
                    }
                }
            }
        }
    });

    while let Some(frame_res) = ws_rx.next().await {
        if conn_cancel.is_cancelled() {
            break;
        }
        let Ok(msg) = frame_res else { break };
        missed_heartbeats.store(0, Ordering::Relaxed);
        match msg {
            Message::Text(text) => {
                let Ok(parsed) = serde_json::from_str::<ClientMuxFrame>(&text) else {
                    let _ = out_tx
                        .send(Message::Close(Some(CloseFrame {
                            code: 1008,
                            reason: "invalid mux frame".into(),
                        })))
                        .await;
                    break;
                };
                match parsed {
                    ClientMuxFrame::Open {
                        stream_id,
                        endpoint,
                        payload,
                    } => {
                        let payload = crate::rpc::controller_payload(payload);
                        if active_streams.lock().contains_key(&stream_id) {
                            send_server_frame(
                                &out_tx,
                                &ServerMuxFrame::Error {
                                    stream_id,
                                    error: RpcFailure::new(
                                        "gateway/duplicate-stream",
                                        "duplicate streamId on active mux connection",
                                    ),
                                },
                            )
                            .await;
                            continue;
                        }
                        if let Some(ra) = gateway.remote_access()
                            && let crate::remote_access::RemoteAccessDecision::Deny { reason } =
                                ra.decide_rpc(&principal, &endpoint, &payload)
                        {
                            send_server_frame(
                                &out_tx,
                                &ServerMuxFrame::Error {
                                    stream_id,
                                    error: RpcFailure::new("remote-access/denied", reason),
                                },
                            )
                            .await;
                            continue;
                        }
                        let Some(opener) = gateway.get_stream(&endpoint) else {
                            send_server_frame(
                                &out_tx,
                                &ServerMuxFrame::Error {
                                    stream_id,
                                    error: RpcFailure::new(
                                        "gateway/not-found",
                                        format!("unknown stream endpoint {endpoint:?}"),
                                    ),
                                },
                            )
                            .await;
                            continue;
                        };

                        let stream_cancel = conn_cancel.child_token();
                        active_streams
                            .lock()
                            .insert(stream_id.clone(), stream_cancel.clone());

                        let (item_tx, mut item_rx) = mpsc::unbounded_channel::<Value>();
                        let out_fwd = out_tx.clone();
                        let sid_fwd = stream_id.clone();
                        let endpoint_fwd = endpoint.clone();
                        let ra_fwd = gateway.remote_access();
                        let principal_fwd = principal.clone();
                        let fwd_handle = tokio::spawn(async move {
                            while let Some(val) = item_rx.recv().await {
                                if endpoint_fwd == "$events"
                                    && let Some(ref ra) = ra_fwd
                                    && val.get("type").and_then(|v| v.as_str()) == Some("emit")
                                {
                                    let ev_name =
                                        val.get("event").and_then(|v| v.as_str()).unwrap_or("");
                                    let ev_args = val.get("args").unwrap_or(&Value::Null);
                                    if matches!(
                                        ra.decide_event(&principal_fwd, ev_name, ev_args),
                                        crate::remote_access::RemoteAccessDecision::Deny { .. }
                                    ) {
                                        continue;
                                    }
                                }
                                send_server_frame(
                                    &out_fwd,
                                    &ServerMuxFrame::Item {
                                        stream_id: sid_fwd.clone(),
                                        value: val,
                                    },
                                )
                                .await;
                            }
                        });

                        let out_end = out_tx.clone();
                        let sid_end = stream_id.clone();
                        let streams_ref = Arc::clone(&active_streams);
                        let principal_run = principal.clone();
                        let endpoint_run = endpoint.clone();
                        tokio::spawn(async move {
                            let res = crate::remote_access::with_invocation(
                                principal_run,
                                endpoint_run,
                                opener(payload, item_tx, stream_cancel),
                            )
                            .await;
                            // Wait for all buffered items to flush to `out_tx` BEFORE sending `End`/`Error`.
                            let _ = fwd_handle.await;
                            streams_ref.lock().remove(&sid_end);
                            match res {
                                Ok(()) => {
                                    send_server_frame(
                                        &out_end,
                                        &ServerMuxFrame::End { stream_id: sid_end },
                                    )
                                    .await;
                                }
                                Err(err) => {
                                    send_server_frame(
                                        &out_end,
                                        &ServerMuxFrame::Error {
                                            stream_id: sid_end,
                                            error: err,
                                        },
                                    )
                                    .await;
                                }
                            }
                        });
                    }
                    ClientMuxFrame::Cancel { stream_id } | ClientMuxFrame::End { stream_id } => {
                        if let Some(tok) = active_streams.lock().remove(&stream_id) {
                            tok.cancel();
                        }
                    }
                    ClientMuxFrame::Item { .. } => {}
                }
            }
            Message::Binary(_) => {
                let _ = out_tx
                    .send(Message::Close(Some(CloseFrame {
                        code: 1003,
                        reason: "text messages required".into(),
                    })))
                    .await;
                break;
            }
            Message::Close(_) => break,
            Message::Ping(_) | Message::Pong(_) => {}
        }
    }

    conn_cancel.cancel();
    let leftovers: Vec<_> = {
        let mut guard = active_streams.lock();
        guard.drain().map(|(_, t)| t).collect()
    };
    for tok in leftovers {
        tok.cancel();
    }
    drop(out_tx);
    let _ = writer_task.await;
}

async fn send_server_frame(tx: &mpsc::Sender<Message>, frame: &ServerMuxFrame) {
    if let Ok(json_str) = serde_json::to_string(frame) {
        let _ = tx.send(Message::Text(json_str.into())).await;
    }
}
