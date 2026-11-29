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
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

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
    pub call_id: String,
    pub questions: Vec<UserQuestionItem>,
}

#[derive(Debug, Clone)]
pub struct UserQuestionWaterfallRequest {
    pub session_id: String,
    pub questions: Vec<UserQuestionItem>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UserQuestionAnsweredEvent {
    pub question_id: String,
    pub session_id: String,
    pub call_id: String,
    pub questions: Vec<UserQuestionItem>,
    pub answers: Vec<UserQuestionAnswer>,
}

struct PendingQuestion {
    tx: oneshot::Sender<Vec<UserQuestionAnswer>>,
    session_id: String,
    call_id: String,
    questions: Vec<UserQuestionItem>,
}

#[derive(Debug, Clone)]
pub enum AskOutcome {
    Answered(Vec<UserQuestionAnswer>),
    Pending {
        call_id: String,
        questions: Vec<UserQuestionItem>,
    },
}

pub struct UserQuestionsService {
    ctx: Context,
    pending: Mutex<HashMap<String, PendingQuestion>>,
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
        match self
            .ask_timed(
                session_id,
                questions,
                timeout,
                &CancellationToken::new(),
                "",
            )
            .await?
        {
            AskOutcome::Answered(answers) => Ok(answers),
            AskOutcome::Pending { .. } => Err(anyhow::anyhow!("question remained pending")),
        }
    }

    pub async fn ask_timed(
        &self,
        session_id: &str,
        questions: Vec<UserQuestionItem>,
        timeout: Option<Duration>,
        cancel: &CancellationToken,
        call_id: &str,
    ) -> anyhow::Result<AskOutcome> {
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
            return Ok(AskOutcome::Answered(answers));
        }

        let qid = format!("uq-{}", random_uuid());
        let (tx, mut rx) = oneshot::channel();
        self.pending.lock().insert(
            qid.clone(),
            PendingQuestion {
                tx,
                session_id: session_id.to_string(),
                call_id: call_id.to_string(),
                questions: questions.clone(),
            },
        );

        self.ctx.emit(
            "user-question/asked",
            &UserQuestionAskedEvent {
                question_id: qid.clone(),
                session_id: session_id.to_string(),
                call_id: call_id.to_string(),
                questions,
            },
        );

        let wait = async {
            match timeout {
                Some(dur) => Ok(match tokio::time::timeout(dur, &mut rx).await {
                    Ok(Ok(answers)) => AskOutcome::Answered(answers),
                    Ok(Err(_)) => anyhow::bail!("question cancelled"),
                    Err(_) => AskOutcome::Pending {
                        call_id: call_id.to_string(),
                        questions: Vec::new(),
                    },
                }),
                None => rx
                    .await
                    .map(AskOutcome::Answered)
                    .map_err(|_| anyhow::anyhow!("question cancelled")),
            }
        };

        tokio::select! {
            _ = cancel.cancelled() => {
                self.pending.lock().remove(&qid);
                Err(anyhow::anyhow!("ABORTED: ask_user_question cancelled"))
            }
            outcome = wait => {
                match outcome {
                    Ok(AskOutcome::Answered(answers)) => {
                        self.pending.lock().remove(&qid);
                        Ok(AskOutcome::Answered(answers))
                    }
                    Ok(AskOutcome::Pending { call_id, .. }) => {
                        let questions = self.pending.lock().get(&qid).map(|p| p.questions.clone()).unwrap_or_default();
                        Ok(AskOutcome::Pending { call_id, questions })
                    }
                    Err(e) => {
                        self.pending.lock().remove(&qid);
                        Err(e)
                    }
                }
            }
        }
    }

    pub fn answer(&self, question_id: &str, answers: Vec<UserQuestionAnswer>) -> bool {
        let Some(pending) = self.pending.lock().remove(question_id) else {
            return false;
        };
        let _ = pending.tx.send(answers.clone());
        self.ctx.emit(
            "user-question/answered",
            &UserQuestionAnsweredEvent {
                question_id: question_id.to_string(),
                session_id: pending.session_id,
                call_id: pending.call_id,
                questions: pending.questions,
                answers,
            },
        );
        true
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

const ASK_USER_DESCRIPTION: &str = "Ask brief, direct, self-contained questions about missing information, preferences, or decisions. Use user-facing terms; assume no knowledge of background work or internal names. Use distinct stable question IDs. An answer item with empty selected and no custom means the user skipped that question: continue without it, do not ask it again, and do not treat the skip as permission. A pending result instead means no answer batch arrived before the timeout and the user can still answer.";
const PENDING_NOTICE: &str = "No answer batch arrived before the timeout. This is pending, not a skipped answer. Continue useful independent work. The user can still answer; their reply will be a user message identified as answer_to_pending_question with this callId and the original questions. Do not treat this as permission.";

fn validate_timeout(timeout: i64) -> anyhow::Result<i64> {
    if timeout != -1 && !(1..=2_147_483).contains(&timeout) {
        anyhow::bail!("timeout must be -1 or a positive integer up to 2147483 seconds");
    }
    Ok(timeout)
}

struct AskUserTool {
    ctx: Context,
    timeout: Option<Duration>,
}

impl ToolDefinition for AskUserTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "ask_user_question".to_string(),
            description: ASK_USER_DESCRIPTION.to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "questions": {
                        "type": "array",
                        "description": "Questions to ask the user.",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": { "type": "string", "description": "Stable id for this question; echoed in the answer." },
                                "question": { "type": "string", "description": "The specific question to ask the user." },
                                "header": { "type": "string", "description": "Optional short heading for the question, such as \"Confirm\" or \"Choose Mode\"." },
                                "options": {
                                    "type": "array",
                                    "description": "Optional choices to show the user. If you recommend one, put it first and append \"(Recommended)\" to that label.",
                                    "items": {
                                        "type": "object",
                                        "properties": {
                                            "label": { "type": "string", "description": "Short user-facing option label." },
                                            "description": { "type": "string", "description": "One sentence explaining the tradeoff or impact." }
                                        },
                                        "required": ["label"]
                                    }
                                },
                                "multi_select": { "type": "boolean", "description": "Whether the user may select more than one option. Defaults to false." }
                            },
                            "required": ["id", "question"]
                        }
                    },
                    "timeout": {
                        "type": "integer",
                        "description": format!("Wait seconds for the entire batch (default {}); omit unless the user specifies a duration. Use -1 only when an answer is required before proceeding.", self.timeout.map(|d| d.as_secs() as i64).unwrap_or(-1))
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
            let raw_q = exec
                .arguments
                .get("questions")
                .cloned()
                .unwrap_or(Value::Null);
            let Ok(questions) = serde_json::from_value::<Vec<UserQuestionItem>>(raw_q) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "invalid questions payload",
                );
            };
            let timeout_secs = match exec.arguments.get("timeout") {
                Some(value) => match value.as_i64() {
                    Some(timeout) => timeout,
                    None => {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "timeout must be -1 or a positive integer up to 2147483 seconds",
                        );
                    }
                },
                None => self.timeout.map(|d| d.as_secs() as i64).unwrap_or(-1),
            };
            if let Err(message) = validate_timeout(timeout_secs) {
                return ToolExecutionResult::err_text(exec.call_id.clone(), message.to_string());
            }
            let mut ids = std::collections::HashSet::new();
            for question in &questions {
                if !ids.insert(question.id.as_str()) {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!(
                            "question id {} must be unique within this call",
                            serde_json::to_string(&question.id).unwrap_or_default()
                        ),
                    );
                }
            }
            let timeout = (timeout_secs >= 0).then(|| Duration::from_secs(timeout_secs as u64));
            match svc
                .ask_timed(
                    exec.session_id.as_str(),
                    questions,
                    timeout,
                    &exec.cancel,
                    exec.call_id.as_str(),
                )
                .await
            {
                Ok(AskOutcome::Answered(answers)) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string(&json!({ "answers": answers })).unwrap_or_default(),
                ),
                Ok(AskOutcome::Pending { call_id, .. }) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string(&json!({
                        "pending": true,
                        "callId": call_id,
                        "message": PENDING_NOTICE,
                    }))
                    .unwrap_or_default(),
                ),
                Err(e) => ToolExecutionResult::err_structured(
                    exec.call_id.clone(),
                    if e.to_string().starts_with("ABORTED:") {
                        "ABORTED"
                    } else {
                        "QUESTION_FAILED"
                    },
                    e.to_string(),
                ),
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
            let timeout_secs = validate_timeout(
                config
                    .get("timeout")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(120),
            )?;
            let timeout = (timeout_secs >= 0).then(|| Duration::from_secs(timeout_secs as u64));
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
        ToolAskUserPlugin
            .apply(&ctx, json!({ "timeout": 10 }))
            .await
            .unwrap();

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

    #[tokio::test]
    async fn timed_timeout_keeps_question_answerable() {
        let ctx = Context::root();
        let svc = UserQuestionsService::new(&ctx);
        let asked = Arc::new(Mutex::new(String::new()));
        let asked_cap = Arc::clone(&asked);
        ctx.on_emit::<UserQuestionAskedEvent, _>("user-question/asked", move |ev| {
            *asked_cap.lock() = ev.question_id.clone();
        });
        let answered = Arc::new(Mutex::new(false));
        let answered_cap = Arc::clone(&answered);
        ctx.on_emit::<UserQuestionAnsweredEvent, _>("user-question/answered", move |ev| {
            *answered_cap.lock() = ev.call_id == "tc-timeout" && ev.answers.len() == 1;
        });

        let outcome = svc
            .ask_timed(
                "s-timeout",
                vec![UserQuestionItem {
                    id: "q1".into(),
                    question: "Continue?".into(),
                    header: None,
                    options: None,
                    multi_select: false,
                }],
                Some(Duration::from_millis(10)),
                &CancellationToken::new(),
                "tc-timeout",
            )
            .await
            .unwrap();
        match outcome {
            AskOutcome::Pending { call_id, questions } => {
                assert_eq!(call_id, "tc-timeout");
                assert_eq!(questions.len(), 1);
            }
            _ => panic!("expected pending outcome"),
        }
        assert!(svc.answer(
            &asked.lock(),
            vec![UserQuestionAnswer {
                id: "q1".into(),
                selected: vec![],
                custom: None
            }],
        ));
        assert!(*answered.lock());
    }

    #[tokio::test]
    async fn timed_tool_rejects_duplicate_question_ids() {
        let ctx = Context::root();
        UserQuestionsService::new(&ctx);
        let tools = ToolsService::new(ctx.clone());
        ToolAskUserPlugin
            .apply(&ctx, json!({ "timeout": 1 }))
            .await
            .unwrap();
        let out = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("tc-duplicate"),
                name: "ask_user_question".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "questions": [
                    { "id": "same", "question": "One?" },
                    { "id": "same", "question": "Two?" }
                ] }),
                session_id: SessionId::new("s-duplicate"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(out.is_error);
        assert!(format!("{:?}", out.content).contains("must be unique"));
    }
}
