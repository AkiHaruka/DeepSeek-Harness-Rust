//! Opt-in request clock & elapsed-duration injection (`time-context`)
//! aligned with `@deepseek-ai/dsh-context-time-context`.

use std::collections::BTreeSet;
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, TimeZone, Utc};
use chrono_tz::Tz;
use dsh_agent::{AgentRegistry, PreStepDecision, PreStepInput};
use dsh_cordis::{BoxFuture, Context, EventOptions, Plugin};
use dsh_llm::{create_user_message, ContentBlock, MessageSource};
use dsh_session::{SessionEvent, SessionEventData, SessionHeader};
use dsh_session_projection::{ProjectionDefinition, SessionProjectionRegistry};
use dsh_util::now_millis;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const DEFAULT_REFRESH_INTERVAL_MS: u64 = 600_000;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimeContextConfig {
    pub time_zone: Option<String>,
    #[serde(default = "default_refresh_interval")]
    pub refresh_interval_ms: u64,
}

fn default_refresh_interval() -> u64 {
    DEFAULT_REFRESH_INTERVAL_MS
}

impl Default for TimeContextConfig {
    fn default() -> Self {
        Self {
            time_zone: None,
            refresh_interval_ms: DEFAULT_REFRESH_INTERVAL_MS,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct TimeContextState {
    last_message_time: Option<u64>,
    last_injection_time: Option<u64>,
    last_turn_injection_time: Option<u64>,
    browser_turn: Option<u64>,
    browser_time_zones: Vec<String>,
}

struct TimeContextProjection;

impl ProjectionDefinition for TimeContextProjection {
    fn key(&self) -> &'static str {
        "timeContext"
    }

    fn state_version(&self) -> u32 {
        3
    }

    fn summary(&self) -> bool {
        false
    }

    fn init(&self, _header: &SessionHeader, _inherited: u64) -> Value {
        serde_json::to_value(TimeContextState::default()).unwrap_or(Value::Null)
    }

    fn apply(&self, state: &Value, event: &SessionEvent) -> Option<Value> {
        let mut st: TimeContextState = serde_json::from_value(state.clone()).unwrap_or_default();
        let mut changed = false;

        match &event.payload {
            SessionEventData::TurnStart { turn } => {
                st.last_turn_injection_time = None;
                st.browser_turn = Some(*turn);
                st.browser_time_zones.clear();
                changed = true;
            }
            SessionEventData::TurnEnd { .. } => {
                if st.last_turn_injection_time.is_some() {
                    st.last_turn_injection_time = None;
                    changed = true;
                }
            }
            SessionEventData::UserMessage(msg) => {
                if st.last_message_time != Some(event.time) {
                    st.last_message_time = Some(event.time);
                    changed = true;
                }
                if let Some(tz) = reported_browser_tz(&msg.source)
                    && st.browser_turn.is_some()
                    && !st.browser_time_zones.contains(&tz)
                {
                    st.browser_time_zones.push(tz);
                    changed = true;
                }
                let is_injected = matches!(
                    &msg.source,
                    MessageSource::Other(v) if v.get("kind").and_then(|k| k.as_str()) == Some("time-context")
                );
                if is_injected {
                    st.last_injection_time = Some(event.time);
                    st.last_turn_injection_time = Some(event.time);
                    changed = true;
                }
            }
            SessionEventData::AssistantMessage { .. } | SessionEventData::ToolResult { .. }
                if st.last_message_time != Some(event.time) =>
            {
                st.last_message_time = Some(event.time);
                changed = true;
            }
            _ => {}
        }

        if changed {
            serde_json::to_value(st).ok()
        } else {
            None
        }
    }

    fn view(&self, _state: &Value) -> Option<Value> {
        None
    }
}

fn reported_browser_tz(source: &MessageSource) -> Option<String> {
    match source {
        MessageSource::Other(v) => v
            .get("clientTimeZone")
            .and_then(|x| x.as_str())
            .map(ToString::to_string),
        _ => None,
    }
}

fn resolve_tz(spec: Option<&str>) -> anyhow::Result<Tz> {
    let Some(raw) = spec else {
        return Ok(Tz::UTC);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed != raw {
        anyhow::bail!("time-context: invalid timeZone {raw:?}");
    }
    Tz::from_str(trimmed).map_err(|_| anyhow::anyhow!("time-context: unsupported timeZone {raw:?}"))
}

pub fn format_elapsed_duration(elapsed_ms: u64) -> String {
    let total_secs = elapsed_ms / 1000;
    let days = total_secs / 86_400;
    let hours = (total_secs % 86_400) / 3600;
    let minutes = (total_secs % 3600) / 60;
    let seconds = total_secs % 60;
    let mut parts = Vec::new();
    if days > 0 {
        parts.push(format!("{days}d"));
    }
    if hours > 0 {
        parts.push(format!("{hours}h"));
    }
    if minutes > 0 {
        parts.push(format!("{minutes}m"));
    }
    parts.push(format!("{seconds}s"));
    parts.join(" ")
}

fn format_timestamp(now_ms: u64, tz: Tz) -> String {
    let secs = (now_ms / 1000) as i64;
    let dt: DateTime<Utc> = Utc
        .timestamp_opt(secs, 0)
        .single()
        .unwrap_or_else(Utc::now);
    let local = dt.with_timezone(&tz);
    format!("{} ({})", local.format("%Y-%m-%d %H:%M:%S %Z"), tz.name())
}

pub struct TimeContextPlugin;

impl Plugin for TimeContextPlugin {
    fn name(&self) -> &'static str {
        "time-context"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["agents", "sessionProjections"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: TimeContextConfig = if config.is_null() {
                TimeContextConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let fallback_tz = resolve_tz(cfg.time_zone.as_deref())?;
            let refresh_ms = cfg.refresh_interval_ms;

            let projections = ctx
                .get::<SessionProjectionRegistry>()
                .ok_or_else(|| anyhow::anyhow!("time-context requires sessionProjections"))?;
            let proj_disposer = projections.register(Arc::new(TimeContextProjection))?;
            ctx.fiber().add_disposer(proj_disposer);

            let ctx_step = ctx.clone();
            let d = ctx.on_waterfall::<PreStepInput, PreStepDecision, _>(
                "agent/pre-step",
                EventOptions {
                    prepend: true,
                    global: false,
                },
                move |input, next| {
                    let ctx_i = ctx_step.clone();
                    Box::pin(async move {
                        let decision = next(input.clone()).await;
                        let PreStepDecision::Enter {
                            mut messages,
                            starts_request_series,
                        } = decision
                        else {
                            return decision;
                        };
                        let Some(agents) = ctx_i.get::<AgentRegistry>() else {
                            return PreStepDecision::Enter {
                                messages,
                                starts_request_series,
                            };
                        };
                        let Some(agent) = agents.get(&input.session_id) else {
                            return PreStepDecision::Enter {
                                messages,
                                starts_request_series,
                            };
                        };
                        let Some(projs) = ctx_i.get::<SessionProjectionRegistry>() else {
                            return PreStepDecision::Enter {
                                messages,
                                starts_request_series,
                            };
                        };
                        let now = now_millis();
                        let state: TimeContextState = projs
                            .state_of(agent.session(), "timeContext")
                            .and_then(|v| serde_json::from_value(v).ok())
                            .unwrap_or_default();

                        if refresh_ms > 0
                            && let Some(last_inj) = state.last_injection_time
                            && now >= last_inj
                            && now - last_inj < refresh_ms
                        {
                            return PreStepDecision::Enter {
                                messages,
                                starts_request_series,
                            };
                        }

                        let previous = if input.step == 1 {
                            state.last_message_time
                        } else {
                            state.last_turn_injection_time
                        };

                        let mut tz_set: BTreeSet<String> = if state.browser_turn == Some(input.turn) {
                            state.browser_time_zones.into_iter().collect()
                        } else {
                            BTreeSet::new()
                        };
                        for m in &messages {
                            if let Some(z) = reported_browser_tz(&m.source) {
                                tz_set.insert(z);
                            }
                        }
                        let mut valid_zones: Vec<Tz> = Vec::new();
                        for z in &tz_set {
                            if let Ok(parsed) = resolve_tz(Some(z)) {
                                valid_zones.push(parsed);
                            }
                        }
                        let selected_tz = if valid_zones.len() == 1 {
                            valid_zones[0]
                        } else {
                            fallback_tz
                        };
                        let browser_line = match valid_zones.len() {
                            0 => "Client browser time zone: unavailable.".to_string(),
                            1 => format!("Client browser time zone: {}.", valid_zones[0].name()),
                            _ => {
                                let names: Vec<&str> = valid_zones.iter().map(|t| t.name()).collect();
                                format!(
                                    "Client browser time zones reported in this turn: {}.",
                                    names.join(", ")
                                )
                            }
                        };
                        let elapsed = match previous {
                            None => "unavailable".to_string(),
                            Some(prev) => format_elapsed_duration(now.saturating_sub(prev)),
                        };
                        let baseline = if input.step == 1 {
                            "model-visible message"
                        } else {
                            "step context"
                        };
                        let text = format!(
                            "Time sampled while preparing turn {}, step {}: {}\n{}\nElapsed since the preceding {}: {}.",
                            input.turn,
                            input.step,
                            format_timestamp(now, selected_tz),
                            browser_line,
                            baseline,
                            elapsed,
                        );
                        messages.push(create_user_message(
                            vec![ContentBlock::Text { text: text.clone() }],
                            MessageSource::Other(json!({
                                "kind": "time-context",
                                "form": "snapshot",
                                "sections": [{ "name": "time-context", "text": text }],
                            })),
                        ));
                        PreStepDecision::Enter {
                            messages,
                            starts_request_series,
                        }
                    })
                },
            );
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}
