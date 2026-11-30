use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::Error as AnyError;
use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_credentials::CredentialsService;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio_util::sync::CancellationToken;

pub type AuthorizationFuture = Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>;
pub type PromptFuture<T> = Pin<Box<dyn Future<Output = anyhow::Result<T>> + Send>>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationMethod {
    pub id: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationNotice {
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationPromptOption {
    pub id: String,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum AuthorizationPromptKind {
    Text {
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        placeholder: Option<String>,
    },
    Secret {
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        placeholder: Option<String>,
    },
    Select {
        message: String,
        options: Vec<AuthorizationPromptOption>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorizationPrompt {
    #[serde(flatten)]
    pub prompt: AuthorizationPromptKind,
    #[serde(skip)]
    pub signal: Option<CancellationToken>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationOutcome {
    pub status: AuthorizationStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuthorizationStatus {
    Authorized,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuthorizationSettlement {
    Authorized,
    Cancelled,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationEntry {
    pub key: String,
    pub label: String,
    pub methods: Vec<AuthorizationMethod>,
    pub in_flight: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationFlowDescription {
    pub key: String,
    pub label: String,
    pub methods: Vec<AuthorizationMethod>,
}

pub struct AuthorizationInteraction {
    pub notify: Arc<dyn Fn(AuthorizationNotice) + Send + Sync>,
    pub prompt: Arc<dyn Fn(AuthorizationPrompt) -> PromptFuture<String> + Send + Sync>,
}

#[derive(Clone)]
pub struct AuthorizationSession {
    pub method: String,
    pub signal: CancellationToken,
    commit: Arc<dyn Fn(Value) -> PromptFuture<()> + Send + Sync>,
    interaction: Arc<AuthorizationInteraction>,
}

impl AuthorizationSession {
    pub async fn commit(&self, record: Value) -> anyhow::Result<()> {
        (self.commit)(record).await
    }
    pub fn notify(&self, notice: AuthorizationNotice) {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (self.interaction.notify)(notice)
        }));
    }
    pub async fn prompt(&self, prompt: AuthorizationPrompt) -> anyhow::Result<String> {
        (self.interaction.prompt)(prompt).await
    }
}

#[derive(Clone)]
pub struct AuthorizationFlow {
    pub key: String,
    pub label: String,
    pub methods: Vec<AuthorizationMethod>,
    pub run: Arc<dyn Fn(AuthorizationSession) -> AuthorizationFuture + Send + Sync>,
}

#[derive(Clone)]
pub struct AuthorizationRequest {
    pub key: String,
    pub method: Option<String>,
    pub interaction: Arc<AuthorizationInteraction>,
    pub signal: Option<CancellationToken>,
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct AuthorizationError {
    pub message: String,
    pub code: String,
}

impl AuthorizationError {
    fn from_code(code: &str, message: impl Into<String>) -> AnyError {
        AnyError::new(Self {
            message: message.into(),
            code: code.to_owned(),
        })
    }
    pub fn code(error: &AnyError) -> Option<&str> {
        error
            .downcast_ref::<Self>()
            .map(|error| error.code.as_str())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct AuthorizationDeclinedError(pub String);

struct RunningAttempt {
    id: String,
    cancel: CancellationToken,
    committing: bool,
}

pub struct AuthorizationService {
    ctx: Context,
    credential_store: Option<Arc<CredentialsService>>,
    flows: Arc<Mutex<Vec<Arc<AuthorizationFlow>>>>,
    running: Arc<Mutex<HashMap<String, RunningAttempt>>>,
}

impl AuthorizationService {
    pub fn new(ctx: &Context, credentials: Arc<CredentialsService>) -> Arc<Self> {
        let service = Arc::new(Self {
            ctx: ctx.clone(),
            credential_store: Some(credentials),
            flows: Arc::new(Mutex::new(Vec::new())),
            running: Arc::new(Mutex::new(HashMap::new())),
        });
        ctx.provide_named("authorization", Arc::clone(&service));
        service
    }

    /// Mount the service before its required provider when the profile lists
    /// authorization first. Operations resolve the provider at begin time, as
    /// Cordis injection does before exposing the upstream service.
    pub fn new_lazy(ctx: &Context) -> Arc<Self> {
        let service = Arc::new(Self {
            ctx: ctx.clone(),
            credential_store: None,
            flows: Arc::new(Mutex::new(Vec::new())),
            running: Arc::new(Mutex::new(HashMap::new())),
        });
        ctx.provide_named("authorization", Arc::clone(&service));
        service
    }

    fn credentials(&self) -> anyhow::Result<Arc<CredentialsService>> {
        if let Some(credentials) = self.credential_store.as_ref() {
            return Ok(Arc::clone(credentials));
        }
        self.ctx
            .get_named("credentials")
            .and_then(|service| service.downcast::<CredentialsService>().ok())
            .ok_or_else(|| anyhow::anyhow!("authorization requires a credentials provider"))
    }

    pub async fn register_flow(
        self: &Arc<Self>,
        flow: AuthorizationFlow,
    ) -> anyhow::Result<Disposer> {
        let mut flows = self.flows.lock();
        if flows.iter().any(|registered| registered.key == flow.key) {
            return Err(AuthorizationError::from_code(
                "DUPLICATE_FLOW",
                format!(
                    "an authorization flow for \"{}\" is already registered",
                    flow.key
                ),
            ));
        }
        let flow = Arc::new(flow);
        flows.push(flow.clone());
        drop(flows);
        let weak = Arc::downgrade(self);
        let flow_key = flow.key.clone();
        Ok(self.ctx.effect(move || {
            if let Some(service) = weak.upgrade() {
                service
                    .flows
                    .lock()
                    .retain(|registered| registered.key != flow_key);
                if let Some(attempt) = service.running.lock().get(&flow_key)
                    && !attempt.committing
                {
                    attempt.cancel.cancel();
                }
            }
        }))
    }

    pub async fn list(&self) -> Vec<AuthorizationEntry> {
        let flows = self.flows.lock();
        let running = self.running.lock();
        flows
            .iter()
            .map(|flow| AuthorizationEntry {
                key: flow.key.clone(),
                label: flow.label.clone(),
                methods: flow.methods.clone(),
                in_flight: running.contains_key(&flow.key),
            })
            .collect()
    }

    pub async fn describe(&self, key: &str) -> Option<AuthorizationEntry> {
        self.list().await.into_iter().find(|entry| entry.key == key)
    }

    pub async fn cancel(&self, key: &str) {
        if let Some(attempt) = self.running.lock().get(key)
            && !attempt.committing
        {
            attempt.cancel.cancel();
        }
    }

    pub async fn begin(
        &self,
        request: AuthorizationRequest,
    ) -> anyhow::Result<AuthorizationOutcome> {
        let flow = self
            .flows
            .lock()
            .iter()
            .find(|flow| flow.key == request.key)
            .cloned()
            .ok_or_else(|| {
                AuthorizationError::from_code(
                    "NO_FLOW",
                    format!(
                        "no authorization flow is registered for \"{}\"",
                        request.key
                    ),
                )
            })?;
        let method = request
            .method
            .clone()
            .or_else(|| flow.methods.first().map(|method| method.id.clone()))
            .unwrap_or_default();
        if !flow.methods.iter().any(|candidate| candidate.id == method) {
            return Err(AuthorizationError::from_code(
                "UNKNOWN_METHOD",
                format!(
                    "authorization flow for \"{}\" offers no method \"{method}\"",
                    request.key
                ),
            ));
        }
        if request
            .signal
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            return Ok(AuthorizationOutcome {
                status: AuthorizationStatus::Cancelled,
            });
        }
        let credentials = self.credentials()?;
        let cancel = CancellationToken::new();
        let attempt_id = dsh_util::random_uuid();
        {
            let mut running = self.running.lock();
            if running.contains_key(&request.key) {
                return Err(AuthorizationError::from_code(
                    "ALREADY_IN_FLIGHT",
                    format!(
                        "an authorization attempt for \"{}\" is already running",
                        request.key
                    ),
                ));
            }
            running.insert(
                request.key.clone(),
                RunningAttempt {
                    id: attempt_id.clone(),
                    cancel: cancel.clone(),
                    committing: false,
                },
            );
        }

        let service_running = self.running.clone();
        let event_context = self.ctx.clone();
        let key = request.key.clone();
        let commit_cancel = cancel.clone();
        let commit_attempt_id = attempt_id.clone();
        let observed_commit = Arc::new(AtomicBool::new(false));
        let observed_by_listener = observed_commit.clone();
        let watched_key = request.key.clone();
        let listener =
            self.ctx
                .on_emit("credentials/record-updated", move |updated_key: &String| {
                    if *updated_key == watched_key {
                        observed_by_listener.store(true, Ordering::SeqCst);
                    }
                });
        let observed_declined = Arc::new(AtomicBool::new(false));
        let declined = observed_declined.clone();
        let surface = request.interaction.clone();
        let interaction = Arc::new(AuthorizationInteraction {
            notify: surface.notify.clone(),
            prompt: Arc::new(move |prompt| {
                let declined = declined.clone();
                let surface = surface.prompt.clone();
                Box::pin(async move {
                    match surface(prompt).await {
                        Err(error)
                            if error.downcast_ref::<AuthorizationDeclinedError>().is_some() =>
                        {
                            declined.store(true, Ordering::SeqCst);
                            Err(error)
                        }
                        result => result,
                    }
                })
            }),
        });
        let commit_credentials = credentials.clone();
        let session = AuthorizationSession {
            method,
            signal: cancel.clone(),
            interaction,
            commit: Arc::new(move |record| {
                let running = service_running.clone();
                let credentials = commit_credentials.clone();
                let ctx = event_context.clone();
                let key = key.clone();
                let cancel = commit_cancel.clone();
                let attempt_id = commit_attempt_id.clone();
                Box::pin(async move {
                    {
                        let mut active = running.lock();
                        let attempt = active.get_mut(&key).ok_or_else(|| {
                            AuthorizationError::from_code(
                                "CANCELLED",
                                "authorization attempt is no longer active",
                            )
                        })?;
                        if attempt.id != attempt_id {
                            return Err(AuthorizationError::from_code(
                                "CANCELLED",
                                "authorization attempt is no longer active",
                            ));
                        }
                        if cancel.is_cancelled() {
                            return Err(AuthorizationError::from_code(
                                "CANCELLED",
                                "authorization attempt is cancelled",
                            ));
                        }
                        attempt.committing = true;
                    }
                    credentials.modify_record(&key, |_| Ok(Some(record)))?;
                    ctx.emit("credentials/record-updated", &key);
                    Ok(())
                })
            }),
        };

        let run = (flow.run)(session);
        tokio::pin!(run);
        let run_result = if let Some(signal) = request.signal.as_ref() {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => None,
                result = &mut run => Some(result),
                _ = signal.cancelled() => {
                    self.cancel(&request.key).await;
                    if self.is_committing(&request.key) { Some(run.await) } else { None }
                }
            }
        } else {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => None,
                result = &mut run => Some(result),
            }
        };
        let result = match run_result {
            None => Ok(AuthorizationOutcome {
                status: AuthorizationStatus::Cancelled,
            }),
            Some(Err(_)) if cancel.is_cancelled() || observed_declined.load(Ordering::SeqCst) => {
                Ok(AuthorizationOutcome {
                    status: AuthorizationStatus::Cancelled,
                })
            }
            Some(Err(error)) => Err(error),
            Some(Ok(()))
                if observed_commit.load(Ordering::SeqCst)
                    && credentials.read_record(&request.key).is_some() =>
            {
                Ok(AuthorizationOutcome {
                    status: AuthorizationStatus::Authorized,
                })
            }
            Some(Ok(())) => Err(AuthorizationError::from_code(
                "NOT_COMMITTED",
                format!(
                    "authorization flow for \"{}\" resolved without committing a credential record in this attempt",
                    request.key
                ),
            )),
        };
        let settlement = match &result {
            Err(_) => AuthorizationSettlement::Failed,
            Ok(AuthorizationOutcome {
                status: AuthorizationStatus::Authorized,
            }) => AuthorizationSettlement::Authorized,
            Ok(AuthorizationOutcome {
                status: AuthorizationStatus::Cancelled,
            }) => AuthorizationSettlement::Cancelled,
        };
        listener.dispose();
        self.running.lock().remove(&request.key);
        self.ctx
            .emit("authorization/settled", &(request.key, settlement));
        result
    }

    fn is_committing(&self, key: &str) -> bool {
        self.running
            .lock()
            .get(key)
            .is_some_and(|attempt| attempt.committing)
    }
}

/// Cordis plugin that mounts the authorization service beside the credentials provider.
pub struct AuthorizationPlugin;

impl Plugin for AuthorizationPlugin {
    fn name(&self) -> &'static str {
        "authorization"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            AuthorizationService::new_lazy(ctx);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    fn make_flow(
        key: &str,
        run: impl Fn(AuthorizationSession) -> AuthorizationFuture + Send + Sync + 'static,
    ) -> AuthorizationFlow {
        AuthorizationFlow {
            key: key.into(),
            label: "Test account".into(),
            methods: vec![AuthorizationMethod {
                id: "oauth".into(),
                label: "OAuth".into(),
            }],
            run: Arc::new(run),
        }
    }

    fn interaction() -> Arc<AuthorizationInteraction> {
        Arc::new(AuthorizationInteraction {
            notify: Arc::new(|_| {}),
            prompt: Arc::new(|_| Box::pin(async { Ok("answer".into()) })),
        })
    }

    fn setup() -> (
        Context,
        Arc<CredentialsService>,
        Arc<AuthorizationService>,
        tempfile::TempDir,
    ) {
        let temp = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let creds = CredentialsService::new(
            &ctx,
            Some(temp.path().join("credentials.yaml")),
            Some(temp.path().to_path_buf()),
        );
        let auth = AuthorizationService::new(&ctx, creds.clone());
        (ctx, creds, auth, temp)
    }

    fn request(key: &str) -> AuthorizationRequest {
        AuthorizationRequest {
            key: key.into(),
            method: None,
            interaction: interaction(),
            signal: None,
        }
    }
    fn record() -> Value {
        json!({"kind":"api-key", "key":"test-secret"})
    }

    #[tokio::test]
    async fn rejects_duplicate_flows_and_lists_in_registration_order() {
        let (_, _, service, _) = setup();
        let first = make_flow("scope/first", |_| Box::pin(async { Ok(()) }));
        let second = make_flow("scope/second", |_| Box::pin(async { Ok(()) }));
        let _one = service.register_flow(first.clone()).await.unwrap();
        let _two = service.register_flow(second).await.unwrap();
        let error = match service.register_flow(first).await {
            Ok(_) => panic!("duplicate flow was accepted"),
            Err(error) => error,
        };
        assert_eq!(AuthorizationError::code(&error), Some("DUPLICATE_FLOW"));
        assert_eq!(
            service
                .list()
                .await
                .iter()
                .map(|entry| entry.key.as_str())
                .collect::<Vec<_>>(),
            ["scope/first", "scope/second"]
        );
    }

    #[tokio::test]
    async fn pre_cancelled_request_does_not_claim_or_run_flow() {
        let (_, _, service, _) = setup();
        let runs = Arc::new(AtomicUsize::new(0));
        let count = runs.clone();
        service
            .register_flow(make_flow("scope/key", move |_| {
                count.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }))
            .await
            .unwrap();
        let signal = CancellationToken::new();
        signal.cancel();
        let mut req = request("scope/key");
        req.signal = Some(signal);
        assert_eq!(
            service.begin(req).await.unwrap().status,
            AuthorizationStatus::Cancelled
        );
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        assert!(!service.describe("scope/key").await.unwrap().in_flight);
    }

    #[tokio::test]
    async fn cancellation_wins_a_race_with_a_flow_that_does_not_finish() {
        let (_, _, service, _) = setup();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let entered_flow = entered.clone();
        let release_flow = release.clone();
        service
            .register_flow(make_flow("scope/key", move |_| {
                let entered = entered_flow.clone();
                let release = release_flow.clone();
                Box::pin(async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok(())
                })
            }))
            .await
            .unwrap();
        let auth = service.clone();
        let task = tokio::spawn(async move { auth.begin(request("scope/key")).await.unwrap() });
        entered.notified().await;
        service.cancel("scope/key").await;
        assert_eq!(task.await.unwrap().status, AuthorizationStatus::Cancelled);
        release.notify_one();
    }

    #[tokio::test]
    async fn commit_admission_is_not_withdrawn_by_later_cancellation() {
        let (_, _, service, _) = setup();
        let committed = Arc::new(Notify::new());
        let flow_notifier = committed.clone();
        service
            .register_flow(make_flow("scope/key", move |session| {
                let committed = flow_notifier.clone();
                Box::pin(async move {
                    session.commit(record()).await?;
                    committed.notify_one();
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    Ok(())
                })
            }))
            .await
            .unwrap();
        let auth = service.clone();
        let task = tokio::spawn(async move { auth.begin(request("scope/key")).await.unwrap() });
        committed.notified().await;
        service.cancel("scope/key").await;
        assert_eq!(task.await.unwrap().status, AuthorizationStatus::Authorized);
    }

    #[tokio::test]
    async fn flow_without_a_commit_is_not_committed() {
        let (_, _, service, _) = setup();
        service
            .register_flow(make_flow("scope/key", |_| Box::pin(async { Ok(()) })))
            .await
            .unwrap();
        let error = service.begin(request("scope/key")).await.unwrap_err();
        assert_eq!(AuthorizationError::code(&error), Some("NOT_COMMITTED"));
    }

    #[tokio::test]
    async fn a_rewrapped_prompt_decline_is_still_cancelled() {
        let (_, _, service, _) = setup();
        service
            .register_flow(make_flow("scope/key", |session| {
                Box::pin(async move {
                    let prompt = AuthorizationPrompt {
                        prompt: AuthorizationPromptKind::Text {
                            message: "Continue?".into(),
                            placeholder: None,
                        },
                        signal: None,
                    };
                    let result = session.prompt(prompt).await;
                    result.map_err(|_| anyhow::anyhow!("surface wrapped the decline"))?;
                    Ok(())
                })
            }))
            .await
            .unwrap();
        let surface = Arc::new(AuthorizationInteraction {
            notify: Arc::new(|_| {}),
            prompt: Arc::new(|_| {
                Box::pin(async {
                    Err(anyhow::Error::new(AuthorizationDeclinedError(
                        "declined".into(),
                    )))
                })
            }),
        });
        let mut req = request("scope/key");
        req.interaction = surface;
        assert_eq!(
            service.begin(req).await.unwrap().status,
            AuthorizationStatus::Cancelled
        );
    }

    #[tokio::test]
    async fn a_flow_error_after_withdrawal_is_cancelled_not_failed() {
        let (_, _, service, _) = setup();
        service
            .register_flow(make_flow("scope/key", |session| {
                Box::pin(async move {
                    session.signal.cancel();
                    Err(anyhow::anyhow!("late failure"))
                })
            }))
            .await
            .unwrap();
        assert_eq!(
            service.begin(request("scope/key")).await.unwrap().status,
            AuthorizationStatus::Cancelled
        );
    }

    #[tokio::test]
    async fn a_settled_session_cannot_commit_during_the_next_attempt() {
        let (_, creds, service, _) = setup();
        let first = Arc::new(tokio::sync::Mutex::<Option<AuthorizationSession>>::new(
            None,
        ));
        let second_started = Arc::new(Notify::new());
        let release_second = Arc::new(Notify::new());
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_flow = attempts.clone();
        let first_flow = first.clone();
        let started_flow = second_started.clone();
        let release_flow = release_second.clone();
        service
            .register_flow(make_flow("scope/key", move |session| {
                let first = first_flow.clone();
                let started = started_flow.clone();
                let release = release_flow.clone();
                let attempts = attempts_flow.clone();
                Box::pin(async move {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    if attempt == 1 {
                        *first.lock().await = Some(session.clone());
                    } else {
                        started.notify_one();
                        release.notified().await;
                    }
                    session.commit(record()).await
                })
            }))
            .await
            .unwrap();
        service.begin(request("scope/key")).await.unwrap();
        let stale = first.lock().await.take().unwrap();
        let error = stale.commit(record()).await.unwrap_err();
        assert_eq!(AuthorizationError::code(&error), Some("CANCELLED"));

        let auth = service.clone();
        let running = tokio::spawn(async move { auth.begin(request("scope/key")).await.unwrap() });
        second_started.notified().await;
        let error = stale.commit(record()).await.unwrap_err();
        assert_eq!(AuthorizationError::code(&error), Some("CANCELLED"));
        assert_eq!(
            creds.read_record("scope/key").unwrap()["key"],
            "test-secret"
        );
        release_second.notify_one();
        assert_eq!(
            running.await.unwrap().status,
            AuthorizationStatus::Authorized
        );
    }

    #[tokio::test]
    async fn settled_listener_panics_are_contained_after_the_key_is_released() {
        let (ctx, _, service, _) = setup();
        let _listener = ctx.on_emit(
            "authorization/settled",
            |_: &(String, AuthorizationSettlement)| panic!("observer failure"),
        );
        service
            .register_flow(make_flow("scope/key", |session| {
                Box::pin(async move { session.commit(record()).await })
            }))
            .await
            .unwrap();
        assert_eq!(
            service.begin(request("scope/key")).await.unwrap().status,
            AuthorizationStatus::Authorized
        );
        assert!(!service.describe("scope/key").await.unwrap().in_flight);
    }
}
