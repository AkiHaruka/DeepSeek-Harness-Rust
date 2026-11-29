//! Durable provider-routed request recovery aligned with `@deepseek-ai/dsh-llm-retry`.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use dsh_agent::{AgentRequestErrorInput, RequestErrorAction};
use dsh_cordis::{BoxFuture, Context, Disposer, EventOptions, NextFn, Plugin};
use dsh_llm::{ResolvedRetryPolicy, RetryMode};
use dsh_session::{
    LlmRetryEventData, LlmRetryStartedEventData, SessionEvent, SessionEventData, SessionHeader,
    SessionStore,
};
use dsh_session_projection::{ProjectionDefinition, SessionProjectionRegistry};
use dsh_util::random_uuid;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RetryStateEntry {
    retry: u32,
    retry_id: String,
}

/// Host-only per-provider/policy retry chain state.
pub struct LlmRetryProjection;

impl ProjectionDefinition for LlmRetryProjection {
    fn key(&self) -> &'static str {
        "llmRetry"
    }

    fn state_version(&self) -> u32 {
        1
    }

    fn summary(&self) -> bool {
        false
    }

    fn init(&self, _header: &SessionHeader, _inherited_event_count: u64) -> Value {
        json!({})
    }

    fn apply(&self, state: &Value, event: &SessionEvent) -> Option<Value> {
        if matches!(
            event.payload,
            SessionEventData::StepStart { .. } | SessionEventData::TurnEnd { .. }
        ) {
            return Some(json!({}));
        }
        let SessionEventData::LlmRetry(data) = &event.payload else {
            return None;
        };
        let key = retry_state_key(&data.provider, &data.policy_key);
        let mut next = state.as_object().cloned().unwrap_or_default();
        let unchanged = next
            .get(&key)
            .and_then(|value| serde_json::from_value::<RetryStateEntry>(value.clone()).ok())
            .is_some_and(|entry| entry.retry == data.retry && entry.retry_id == data.retry_id);
        if unchanged {
            return None;
        }
        next.insert(
            key,
            serde_json::to_value(RetryStateEntry {
                retry: data.retry,
                retry_id: data.retry_id.clone(),
            })
            .expect("retry state serializes"),
        );
        Some(Value::Object(next))
    }

    fn view(&self, _state: &Value) -> Option<Value> {
        None
    }
}

fn js_number(value: f64) -> Value {
    if value.is_finite() && value.fract() == 0.0 {
        json!(value as i64)
    } else {
        json!(value)
    }
}

fn retry_policy_key(policy: &ResolvedRetryPolicy) -> String {
    let value = match policy.mode {
        RetryMode::Always => json!([
            "always",
            policy.base_delay_ms,
            policy.max_delay_ms,
            js_number(policy.jitter_ratio),
        ]),
        RetryMode::Normal => {
            let mut codes = policy.retryable_codes.clone();
            codes.sort_by(|left, right| left.encode_utf16().cmp(right.encode_utf16()));
            json!([
                "normal",
                policy.max_retries,
                codes,
                policy.base_delay_ms,
                policy.max_delay_ms,
                js_number(policy.jitter_ratio),
            ])
        }
    };
    serde_json::to_string(&value).expect("retry policy key serializes")
}

fn retry_state_key(provider: &str, policy_key: &str) -> String {
    serde_json::to_string(&json!([provider, policy_key])).expect("retry state key serializes")
}

fn previous_retry(state: &Value, key: &str) -> Option<RetryStateEntry> {
    let value = state.as_object()?.get(key)?;
    serde_json::from_value(value.clone()).ok()
}

fn random_sample() -> f64 {
    let uuid = random_uuid();
    let hex = uuid.replace('-', "");
    let value = u64::from_str_radix(hex.get(..16).unwrap_or("0"), 16).unwrap_or(0);
    value as f64 / (u64::MAX as f64 + 1.0)
}

/// Local exponential backoff with upstream's symmetric jitter and cap.
pub fn local_delay_ms(policy: &ResolvedRetryPolicy, retry: u32, random: f64) -> f64 {
    let exponent = retry.saturating_sub(1).min(1024);
    let exponential = if policy.base_delay_ms == 0 {
        0
    } else if exponent >= 64 {
        policy.max_delay_ms
    } else {
        policy
            .base_delay_ms
            .saturating_mul(1u64 << exponent)
            .min(policy.max_delay_ms)
    };
    let jitter = 1.0 - policy.jitter_ratio + 2.0 * policy.jitter_ratio * random.clamp(0.0, 1.0);
    (exponential as f64 * jitter).min(policy.max_delay_ms as f64)
}

/// Compatibility helper retained for focused policy tests.
#[cfg(test)]
pub fn retry_delay_ms(
    policy: &ResolvedRetryPolicy,
    retry: u32,
    provider_delay_ms: Option<u64>,
) -> Option<f64> {
    if let Some(delay) = provider_delay_ms.filter(|delay| *delay > 0) {
        if delay > policy.max_delay_ms {
            if policy.mode == RetryMode::Normal {
                return None;
            }
            return Some(local_delay_ms(policy, retry, 0.5));
        }
        return Some(delay as f64);
    }
    Some(local_delay_ms(policy, retry, 0.5))
}

fn validate_config(config: &Value) -> anyhow::Result<()> {
    let Some(object) = config.as_object() else {
        anyhow::bail!("llm-retry: config must be an object");
    };
    if let Some(key) = object.keys().next() {
        if key == "retryPolicy" {
            anyhow::bail!("llm-retry: retryPolicy belongs under each provider configuration");
        }
        anyhow::bail!("llm-retry: unknown key \"{}\"", key);
    }
    Ok(())
}

/// Provider-routed normal or unbounded request recovery.
pub struct LlmRetryPlugin;

impl Plugin for LlmRetryPlugin {
    fn name(&self) -> &'static str {
        "llm-retry"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["agents", "sessionProjections"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let config = if config.is_null() { json!({}) } else { config };
            validate_config(&config)?;
            let registry = ctx
                .get::<SessionProjectionRegistry>()
                .ok_or_else(|| anyhow::anyhow!("sessionProjections service not available"))?;
            let projection = registry.register(Arc::new(LlmRetryProjection))?;
            ctx.fiber().add_disposer(projection);

            let lifetime = CancellationToken::new();
            let disposed = Arc::new(AtomicBool::new(false));
            let active: Arc<Mutex<HashSet<u64>>> = Arc::new(Mutex::new(HashSet::new()));
            let next_operation = Arc::new(AtomicU64::new(1));
            let ctx_for_recovery = ctx.clone();
            let lifetime_for_recovery = lifetime.clone();
            let disposed_for_recovery = Arc::clone(&disposed);
            let active_for_recovery = Arc::clone(&active);
            let next_operation_for_recovery = Arc::clone(&next_operation);

            let listener = ctx.on_waterfall::<AgentRequestErrorInput, RequestErrorAction, _>(
                "agent/request-error",
                EventOptions::default(),
                move |input, next| {
                    let operation = next_operation_for_recovery.fetch_add(1, Ordering::Relaxed);
                    active_for_recovery.lock().insert(operation);
                    let ctx_inner = ctx_for_recovery.clone();
                    let lifetime_inner = lifetime_for_recovery.clone();
                    let disposed_inner = Arc::clone(&disposed_for_recovery);
                    let active_inner = Arc::clone(&active_for_recovery);
                    Box::pin(async move {
                        let result = recover(
                            &ctx_inner,
                            input,
                            Some(next),
                            &lifetime_inner,
                            &disposed_inner,
                        )
                        .await;
                        active_inner.lock().remove(&operation);
                        result
                    })
                },
            );
            ctx.fiber().add_disposer(listener);

            let lifetime_for_cleanup = lifetime.clone();
            let disposed_for_cleanup = Arc::clone(&disposed);
            let active_for_cleanup = Arc::clone(&active);
            let cleanup = Disposer::new(move || {
                disposed_for_cleanup.store(true, Ordering::Release);
                lifetime_for_cleanup.cancel();
                // Every active recovery selects on lifetime cancellation before its next write.
                let _ = active_for_cleanup.lock().len();
            });
            ctx.fiber().add_disposer(cleanup);
            Ok(())
        })
    }
}

async fn delegate(
    next: &mut Option<NextFn<AgentRequestErrorInput, RequestErrorAction>>,
    input: AgentRequestErrorInput,
) -> RequestErrorAction {
    next.take().expect("retry downstream delegated once")(input).await
}

async fn recover(
    ctx: &Context,
    input: AgentRequestErrorInput,
    mut next: Option<NextFn<AgentRequestErrorInput, RequestErrorAction>>,
    lifetime: &CancellationToken,
    disposed: &AtomicBool,
) -> RequestErrorAction {
    let Some(policy) = input.retry_policy.clone() else {
        return delegate(&mut next, input).await;
    };
    if input.cancel.is_cancelled() || lifetime.is_cancelled() || disposed.load(Ordering::Acquire) {
        return RequestErrorAction::Terminal;
    }

    if policy.mode == RetryMode::Always {
        let downstream = delegate(&mut next, input.clone()).await;
        if input.cancel.is_cancelled()
            || lifetime.is_cancelled()
            || disposed.load(Ordering::Acquire)
        {
            return RequestErrorAction::Terminal;
        }
        if downstream == RequestErrorAction::Retry {
            return downstream;
        }
    } else if !policy.allows(&input.failure.code) {
        return delegate(&mut next, input).await;
    }

    let Some(session) = ctx
        .get::<SessionStore>()
        .and_then(|store| store.get(&input.session_id))
    else {
        return RequestErrorAction::Terminal;
    };
    let Some(registry) = ctx.get::<SessionProjectionRegistry>() else {
        return RequestErrorAction::Terminal;
    };
    let Some(raw_state) = registry.state_of(&session, "llmRetry") else {
        return RequestErrorAction::Terminal;
    };
    let policy_key = retry_policy_key(&policy);
    let key = retry_state_key(&input.provider, &policy_key);
    let previous = previous_retry(&raw_state, &key);
    let previous_retry = previous.as_ref().map(|entry| entry.retry).unwrap_or(0);
    if policy.mode == RetryMode::Normal && previous_retry >= policy.max_retries {
        return delegate(&mut next, input).await;
    }
    let retry = previous_retry + 1;
    let retry_id = previous
        .map(|entry| entry.retry_id)
        .unwrap_or_else(random_uuid);

    let delay_ms = if let Some(delay) = input
        .failure
        .provider_retry_after_ms
        .filter(|value| *value > 0)
    {
        if delay > policy.max_delay_ms {
            if policy.mode == RetryMode::Normal {
                return delegate(&mut next, input).await;
            }
            local_delay_ms(&policy, retry, random_sample())
        } else {
            delay as f64
        }
    } else {
        local_delay_ms(&policy, retry, random_sample())
    };

    let event = LlmRetryEventData {
        retry_id: retry_id.clone(),
        turn: input.turn,
        step: input.step,
        provider: input.provider.clone(),
        mode: policy.mode,
        policy_key,
        retry,
        max_retries: (policy.mode == RetryMode::Normal).then_some(policy.max_retries),
        delay_ms,
        failure: input.failure.clone(),
    };
    if session
        .append(SessionEventData::LlmRetry(event), None, None)
        .is_err()
    {
        return RequestErrorAction::Terminal;
    }

    tokio::select! {
        _ = input.cancel.cancelled() => return RequestErrorAction::Terminal,
        _ = lifetime.cancelled() => return RequestErrorAction::Terminal,
        _ = tokio::time::sleep(Duration::from_secs_f64(delay_ms / 1000.0)) => {}
    }
    if input.cancel.is_cancelled() || lifetime.is_cancelled() || disposed.load(Ordering::Acquire) {
        return RequestErrorAction::Terminal;
    }
    if session
        .append(
            SessionEventData::LlmRetryStarted(LlmRetryStartedEventData {
                retry_id,
                turn: input.turn,
                step: input.step,
                retry,
            }),
            None,
            None,
        )
        .is_err()
    {
        return RequestErrorAction::Terminal;
    }
    RequestErrorAction::Retry
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_llm::{LlmFailure, RetryMode};
    use dsh_util::{SessionId, SessionSeq};

    fn event(payload: SessionEventData, seq: u64) -> SessionEvent {
        SessionEvent {
            payload,
            seq: SessionSeq(seq),
            time: seq,
            ignorable: None,
            surface_op: None,
            source_event_seqs: None,
        }
    }

    fn retry_event(retry: u32, retry_id: &str) -> SessionEventData {
        SessionEventData::LlmRetry(LlmRetryEventData {
            retry_id: retry_id.into(),
            turn: 1,
            step: 1,
            provider: "mock".into(),
            mode: RetryMode::Normal,
            policy_key: r#"["normal",2,["SERVER"],500,10000,0.1]"#.into(),
            retry,
            max_retries: Some(2),
            delay_ms: 450.0,
            failure: LlmFailure {
                message: "busy".into(),
                code: "SERVER".into(),
                status: None,
                provider_retry_after_ms: None,
                request_id: None,
                offload_images: None,
            },
        })
    }

    #[test]
    fn projection_reuses_chain_and_resets_at_step_and_turn_boundaries() {
        let projection = LlmRetryProjection;
        let mut state = projection.init(
            &SessionHeader {
                version: 4,
                id: SessionId::new("retry-projection"),
                created_at: 0,
                cwd: None,
                parent_session: None,
                is_seeded: false,
                origin: None,
                delegation_depth: None,
                agent_preset: None,
            },
            0,
        );
        state = projection
            .apply(&state, &event(retry_event(1, "chain"), 0))
            .unwrap();
        assert_eq!(
            previous_retry(
                &state,
                &retry_state_key("mock", r#"["normal",2,["SERVER"],500,10000,0.1]"#)
            )
            .unwrap()
            .retry,
            1
        );
        assert!(
            projection
                .apply(&state, &event(retry_event(1, "chain"), 1))
                .is_none()
        );
        state = projection
            .apply(&state, &event(retry_event(2, "chain"), 2))
            .unwrap();
        assert_eq!(
            previous_retry(
                &state,
                &retry_state_key("mock", r#"["normal",2,["SERVER"],500,10000,0.1]"#)
            )
            .unwrap()
            .retry,
            2
        );
        state = projection
            .apply(
                &state,
                &event(SessionEventData::StepStart { turn: 1, step: 2 }, 3),
            )
            .unwrap();
        assert_eq!(state, json!({}));
        state = projection
            .apply(&state, &event(retry_event(1, "chain"), 4))
            .unwrap();
        state = projection
            .apply(
                &state,
                &event(
                    SessionEventData::TurnEnd {
                        turn: 1,
                        reason: dsh_session::TurnEndReason::Completed,
                    },
                    5,
                ),
            )
            .unwrap();
        assert_eq!(state, json!({}));
    }

    #[test]
    fn normal_mode_stops_on_provider_delay_above_cap() {
        let policy = ResolvedRetryPolicy {
            jitter_ratio: 0.0,
            ..ResolvedRetryPolicy::default()
        };
        assert_eq!(
            retry_delay_ms(&policy, 1, Some(policy.max_delay_ms + 1)),
            None
        );
        let always = ResolvedRetryPolicy {
            mode: RetryMode::Always,
            ..policy
        };
        assert_eq!(
            retry_delay_ms(&always, 1, Some(always.max_delay_ms + 1)),
            Some(always.base_delay_ms as f64)
        );
    }

    #[test]
    fn local_backoff_matches_symmetric_jitter_bounds() {
        let policy = ResolvedRetryPolicy {
            jitter_ratio: 0.1,
            ..ResolvedRetryPolicy::default()
        };
        assert_eq!(local_delay_ms(&policy, 1, 0.0), 450.0);
        assert_eq!(local_delay_ms(&policy, 2, 1.0), 1_100.0);
        let zero = ResolvedRetryPolicy {
            base_delay_ms: 1,
            max_delay_ms: 1,
            jitter_ratio: 1.0,
            ..policy
        };
        assert_eq!(local_delay_ms(&zero, 1, 0.0), 0.0);
        assert_eq!(local_delay_ms(&zero, 100, 0.5), 1.0);
        let zero_base = ResolvedRetryPolicy {
            base_delay_ms: 0,
            max_delay_ms: 10_000,
            jitter_ratio: 0.0,
            ..Default::default()
        };
        assert_eq!(local_delay_ms(&zero_base, 100, 0.5), 0.0);
        let uncapped = ResolvedRetryPolicy {
            base_delay_ms: 1,
            max_delay_ms: u64::MAX,
            jitter_ratio: 0.0,
            ..Default::default()
        };
        assert_eq!(local_delay_ms(&uncapped, 64, 0.5), (1u64 << 63) as f64);
    }

    #[test]
    fn policy_key_is_canonical_and_sorted() {
        let policy = ResolvedRetryPolicy {
            retryable_codes: vec!["SERVER".into(), "RATE_LIMIT".into()],
            ..ResolvedRetryPolicy::default()
        };
        assert_eq!(
            retry_policy_key(&policy),
            r#"["normal",5,["RATE_LIMIT","SERVER"],500,10000,0.1]"#
        );
        let always = ResolvedRetryPolicy {
            mode: RetryMode::Always,
            jitter_ratio: 1.0,
            ..policy
        };
        assert_eq!(retry_policy_key(&always), r#"["always",500,10000,1]"#);
    }

    #[tokio::test]
    async fn cancellation_after_decision_never_writes_retry_started() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        SessionProjectionRegistry::new(&ctx);
        LlmRetryPlugin.apply(&ctx, json!({})).await.unwrap();
        let session = store
            .create(
                SessionId::new("retry-cancel"),
                dsh_session::SessionHeaderMeta::default(),
            )
            .unwrap();
        session
            .append(SessionEventData::TurnStart { turn: 1 }, None, None)
            .unwrap();
        session
            .append(SessionEventData::StepStart { turn: 1, step: 1 }, None, None)
            .unwrap();
        let cancel = CancellationToken::new();
        let task = tokio::spawn({
            let ctx = ctx.clone();
            let cancel = cancel.clone();
            async move {
                ctx.waterfall::<AgentRequestErrorInput, RequestErrorAction, _>(
                    "agent/request-error",
                    AgentRequestErrorInput {
                        session_id: SessionId::new("retry-cancel"),
                        turn: 1,
                        step: 1,
                        attempt: 1,
                        provider: "mock".into(),
                        failure: LlmFailure {
                            message: "busy".into(),
                            code: "SERVER".into(),
                            status: None,
                            provider_retry_after_ms: None,
                            request_id: None,
                            offload_images: None,
                        },
                        retry_policy: Some(ResolvedRetryPolicy {
                            base_delay_ms: 60_000,
                            max_delay_ms: 60_000,
                            jitter_ratio: 0.0,
                            ..Default::default()
                        }),
                        cancel,
                    },
                    |_| Box::pin(async { RequestErrorAction::Terminal }),
                )
                .await
            }
        });
        for _ in 0..100 {
            if session
                .snapshot_events()
                .iter()
                .any(|event| matches!(event.payload, SessionEventData::LlmRetry(_)))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            session
                .snapshot_events()
                .iter()
                .any(|event| matches!(event.payload, SessionEventData::LlmRetry(_)))
        );
        cancel.cancel();
        assert_eq!(task.await.unwrap(), RequestErrorAction::Terminal);
        assert!(
            !session
                .snapshot_events()
                .iter()
                .any(|event| matches!(event.payload, SessionEventData::LlmRetryStarted(_)))
        );
    }

    #[tokio::test]
    async fn always_mode_delegates_first_then_retries_terminal_downstream() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        SessionProjectionRegistry::new(&ctx);
        LlmRetryPlugin.apply(&ctx, json!({})).await.unwrap();
        let session = store
            .create(
                SessionId::new("retry-always"),
                dsh_session::SessionHeaderMeta::default(),
            )
            .unwrap();
        session
            .append(SessionEventData::TurnStart { turn: 1 }, None, None)
            .unwrap();
        session
            .append(SessionEventData::StepStart { turn: 1, step: 1 }, None, None)
            .unwrap();
        let action = ctx
            .waterfall::<AgentRequestErrorInput, RequestErrorAction, _>(
                "agent/request-error",
                AgentRequestErrorInput {
                    session_id: SessionId::new("retry-always"),
                    turn: 1,
                    step: 1,
                    attempt: 1,
                    provider: "mock".into(),
                    failure: LlmFailure {
                        message: "fatal".into(),
                        code: "AUTH".into(),
                        status: None,
                        provider_retry_after_ms: None,
                        request_id: None,
                        offload_images: None,
                    },
                    retry_policy: Some(ResolvedRetryPolicy {
                        mode: RetryMode::Always,
                        base_delay_ms: 1,
                        max_delay_ms: 1,
                        jitter_ratio: 0.0,
                        ..Default::default()
                    }),
                    cancel: CancellationToken::new(),
                },
                |_| Box::pin(async { RequestErrorAction::Terminal }),
            )
            .await;
        assert_eq!(action, RequestErrorAction::Retry);
        let retry = session
            .snapshot_events()
            .into_iter()
            .find_map(|event| match event.payload {
                SessionEventData::LlmRetry(retry) => Some(retry),
                _ => None,
            })
            .unwrap();
        assert_eq!(retry.mode, RetryMode::Always);
        assert_eq!(retry.max_retries, None);
    }

    #[test]
    fn retry_events_round_trip_without_surface_metadata() {
        let payload = retry_event(1, "chain");
        let original = event(payload.clone(), 3);
        let value = serde_json::to_value(&original).unwrap();
        assert_eq!(value["type"], "llm/retry");
        assert_eq!(value["data"]["maxRetries"], 2);
        assert_eq!(value["data"]["delayMs"].as_u64(), Some(450));
        assert!(value.get("surfaceOp").is_none());
        let decoded: SessionEvent = serde_json::from_value(value).unwrap();
        assert_eq!(decoded, original);
    }
}
