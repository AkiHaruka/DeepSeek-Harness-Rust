use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::rpc::{RpcFailure, TypertGatewayService};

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
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Message>();
    let mut active_streams: HashMap<String, CancellationToken> = HashMap::new();
    let conn_cancel = CancellationToken::new();

    let writer_cancel = conn_cancel.clone();
    let writer_task = tokio::spawn(async move {
        let mut ping_interval = tokio::time::interval(Duration::from_millis(heartbeat_ms.max(500)));
        loop {
            tokio::select! {
                _ = writer_cancel.cancelled() => break,
                _ = ping_interval.tick() => {
                    if ws_tx.send(Message::Ping(Vec::new().into())).await.is_err() {
                        break;
                    }
                }
                msg = out_rx.recv() => {
                    match msg {
                        Some(m) => {
                            if ws_tx.send(m).await.is_err() {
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
        let Ok(msg) = frame_res else { break };
        match msg {
            Message::Text(text) => {
                let Ok(parsed) = serde_json::from_str::<ClientMuxFrame>(&text) else {
                    continue;
                };
                match parsed {
                    ClientMuxFrame::Open {
                        stream_id,
                        endpoint,
                        payload,
                    } => {
                        if let Some(prev) = active_streams.remove(&stream_id) {
                            prev.cancel();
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
                            );
                            continue;
                        };

                        let stream_cancel = conn_cancel.child_token();
                        active_streams.insert(stream_id.clone(), stream_cancel.clone());

                        let (item_tx, mut item_rx) = mpsc::unbounded_channel::<Value>();
                        let out_fwd = out_tx.clone();
                        let sid_fwd = stream_id.clone();
                        tokio::spawn(async move {
                            while let Some(val) = item_rx.recv().await {
                                send_server_frame(
                                    &out_fwd,
                                    &ServerMuxFrame::Item {
                                        stream_id: sid_fwd.clone(),
                                        value: val,
                                    },
                                );
                            }
                        });

                        let out_end = out_tx.clone();
                        let sid_end = stream_id.clone();
                        tokio::spawn(async move {
                            let res = opener(payload, item_tx, stream_cancel.clone()).await;
                            match res {
                                Ok(()) => send_server_frame(
                                    &out_end,
                                    &ServerMuxFrame::End { stream_id: sid_end },
                                ),
                                Err(err) => send_server_frame(
                                    &out_end,
                                    &ServerMuxFrame::Error {
                                        stream_id: sid_end,
                                        error: err,
                                    },
                                ),
                            }
                        });
                    }
                    ClientMuxFrame::Cancel { stream_id } | ClientMuxFrame::End { stream_id } => {
                        if let Some(tok) = active_streams.remove(&stream_id) {
                            tok.cancel();
                        }
                    }
                    ClientMuxFrame::Item { .. } => {}
                }
            }
            Message::Close(_) => break,
            Message::Ping(_) | Message::Pong(_) | Message::Binary(_) => {}
        }
    }

    conn_cancel.cancel();
    for (_, tok) in active_streams {
        tok.cancel();
    }
    drop(out_tx);
    let _ = writer_task.await;
}

fn send_server_frame(tx: &mpsc::UnboundedSender<Message>, frame: &ServerMuxFrame) {
    if let Ok(json_str) = serde_json::to_string(frame) {
        let _ = tx.send(Message::Text(json_str.into()));
    }
}
