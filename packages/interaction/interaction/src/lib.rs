//! Suspendable user-question service (`ctx.userQuestions`) and `ask_user_question` tool
//! aligned with `@deepseek-ai/dsh-user-questions` & `@deepseek-ai/dsh-tool-ask-user`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::random_uuid;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::oneshot;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserQuestionOption {
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserQuestionItem {
    pub id: String,
    pub question: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub header: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub options: Option<Vec<UserQuestionOption>>,
    #[serde(default)]
    pub multi_select: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserQuestionAnswer {
    pub id: String,
    pub selected: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub custom: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UserQuestionAskedEvent {
    pub question_id: String,
    pub session_id: String,
    pub questions: Vec<UserQuestionItem>,
}

#[derive(Debug, Clone)]
pub struct UserQuestionWaterfallRequest {
    pub session_id: String,
    pub questions: Vec<UserQuestionItem>,
}

pub struct UserQuestionsService {
    ctx: Context,
    pending: Mutex<HashMap<String, oneshot::Sender<Vec<UserQuestionAnswer>>>>,
}

impl UserQuestionsService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            pending: Mutex::new(HashMap::new()),
        });
        ctx.provide_named("userQuestions", Arc::clone(&svc));
        svc
    }

    pub async fn ask(
        &self,
        session_id: &str,
        questions: Vec<UserQuestionItem>,
        timeout: Option<Duration>,
    ) -> anyhow::Result<Vec<UserQuestionAnswer>> {
        let wf_req = UserQuestionWaterfallRequest {
            session_id: session_id.to_string(),
            questions: questions.clone(),
        };
        if let Some(answers) = self
            .ctx
            .waterfall::<UserQuestionWaterfallRequest, Option<Vec<UserQuestionAnswer>>, _>(
                "user-questions/request",
                wf_req,
                |_| Box::pin(async { None }),
            )
            .await
        {
            return Ok(answers);
        }

        let qid = format!("uq-{}", random_uuid());
        let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(qid.clone(), tx);

        self.ctx.emit(
            "user-question/asked",
            &UserQuestionAskedEvent {
                question_id: qid.clone(),
                session_id: session_id.to_string(),
                questions,
            },
        );

        let res = match timeout {
            Some(dur) => match tokio::time::timeout(dur, rx).await {
                Ok(Ok(ans)) => Ok(ans),
                Ok(Err(_)) => Err(anyhow::anyhow!("question cancelled")),
                Err(_) => Err(anyhow::anyhow!("user question timed out")),
            },
            None => rx.await.map_err(|_| anyhow::anyhow!("question cancelled")),
        };
        self.pending.lock().remove(&qid);
        res
    }

    pub fn answer(&self, question_id: &str, answers: Vec<UserQuestionAnswer>) -> bool {
        if let Some(tx) = self.pending.lock().remove(question_id) {
            tx.send(answers).is_ok()
        } else {
            false
        }
    }
}

pub struct UserQuestionsPlugin;
impl Plugin for UserQuestionsPlugin {
    fn name(&self) -> &'static str {
        "user-questions"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            UserQuestionsService::new(ctx);
            Ok(())
        })
    }
}

struct AskUserTool {
    ctx: Context,
    timeout: Option<Duration>,
}

impl ToolDefinition for AskUserTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "ask_user_question".to_string(),
            description: "Ask the user a concise question when you need confirmation, a choice, or missing information before proceeding.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "questions": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": { "type": "string" },
                                "question": { "type": "string" },
                                "header": { "type": "string" },
                                "options": {
                                    "type": "array",
                                    "items": {
                                        "type": "object",
                                        "properties": {
                                            "label": { "type": "string" },
                                            "description": { "type": "string" }
                                        },
                                        "required": ["label"]
                                    }
                                },
                                "multi_select": { "type": "boolean" }
                            },
                            "required": ["id", "question"]
                        }
                    }
                },
                "required": ["questions"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(svc) = self
                .ctx
                .get_named("userQuestions")
                .and_then(|a| a.downcast::<UserQuestionsService>().ok())
            else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "userQuestions service is not available",
                );
            };
            let raw_q = exec.arguments.get("questions").cloned().unwrap_or(Value::Null);
            let Ok(questions) = serde_json::from_value::<Vec<UserQuestionItem>>(raw_q) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "invalid questions payload",
                );
            };
            let timeout = self.timeout;
            tokio::select! {
                _ = exec.cancel.cancelled() => {
                    ToolExecutionResult::err_text(exec.call_id.clone(), "cancelled")
                }
                res = svc.ask(exec.session_id.as_str(), questions, timeout) => match res {
                    Ok(answers) => ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        serde_json::to_string(&json!({ "answers": answers })).unwrap_or_default(),
                    ),
                    Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
                }
            }
        })
    }
}

pub struct ToolAskUserPlugin;
impl Plugin for ToolAskUserPlugin {
    fn name(&self) -> &'static str {
        "tool-ask-user"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["tools", "userQuestions"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get_named("tools")
                .and_then(|a| a.downcast::<ToolsService>().ok())
                .ok_or_else(|| anyhow::anyhow!("tools service not mounted"))?;
            let timeout_secs = config.get("timeout").and_then(|v| v.as_i64()).unwrap_or(120);
            let timeout = if timeout_secs > 0 {
                Some(Duration::from_secs(timeout_secs as u64))
            } else {
                None
            };
            let d = tools.register(Arc::new(AskUserTool {
                ctx: ctx.clone(),
                timeout,
            }));
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_util::{SessionId, ToolCallId};
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn ask_suspends_and_resolves_on_answer() {
        let ctx = Context::root();
        let svc = UserQuestionsService::new(&ctx);
        let latest_qid = Arc::new(Mutex::new(String::new()));
        let cap = Arc::clone(&latest_qid);
        ctx.on_emit::<UserQuestionAskedEvent, _>("user-question/asked", move |ev| {
            *cap.lock() = ev.question_id.clone();
        });

        let tools = ToolsService::new(ctx.clone());
        ToolAskUserPlugin.apply(&ctx, json!({ "timeout": 10 })).await.unwrap();

        let exec = ToolExecution {
            call_id: ToolCallId::new("tc-1"),
            name: "ask_user_question".into(),
            raw_arguments: "{}".into(),
            arguments: json!({
                "questions": [{ "id": "q1", "question": "Proceed?" }]
            }),
            session_id: SessionId::new("s-1"),
            scope: None,
            cancel: CancellationToken::new(),
            model_provider: None,
            model_name: None,
        };
        let svc_c = Arc::clone(&svc);
        let qid_c = Arc::clone(&latest_qid);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let qid = qid_c.lock().clone();
            assert!(svc_c.answer(
                &qid,
                vec![UserQuestionAnswer {
                    id: "q1".into(),
                    selected: vec!["Yes".into()],
                    custom: None,
                }]
            ));
        });

        let out = tools.execute_one(exec).await;
        assert!(!out.is_error);
        let txt = format!("{:?}", out.content);
        assert!(txt.contains("Yes"));
    }
}
