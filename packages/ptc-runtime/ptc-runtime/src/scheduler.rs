//! Submission-ordered staged scheduler for PTC nested tool calls.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use dsh_cordis::{Context, Disposer, EventOptions};
use dsh_llm::{ContentBlock, extract_text_content};
use dsh_sandbox::SandboxMode;
use dsh_session::{Session, SessionEventData, SessionEventNotification};
use dsh_tools::{
    PreparedTool, ToolExecution, ToolExecutionMode, ToolExecutionResult, ToolsService,
};
use dsh_util::SessionId;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Session-scoped PTC call admission and reset coordination, corresponding to upstream `ptc-calls.ts`.
pub struct PtcCalls {
    state: Arc<CallsState>,
    _event_listener: Disposer,
}

struct CallsState {
    calls: Mutex<HashMap<SessionId, Vec<Arc<TrackedCall>>>>,
    resets: Mutex<HashMap<SessionId, Arc<TrackedReset>>>,
    disposed: AtomicBool,
}

struct TrackedCall {
    mode: Option<SandboxMode>,
    cancel: CancellationToken,
    done: watch::Receiver<bool>,
}

struct TrackedReset {
    settled: AtomicBool,
    result: watch::Receiver<Option<Result<(), String>>>,
}

impl PtcCalls {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let state = Arc::new(CallsState {
            calls: Mutex::new(HashMap::new()),
            resets: Mutex::new(HashMap::new()),
            disposed: AtomicBool::new(false),
        });
        let event_state = Arc::clone(&state);
        let listener = ctx.event_bus().on_emit(
            "session/event",
            None,
            EventOptions { global: true, ..EventOptions::default() },
            move |notification: &SessionEventNotification| {
                let SessionEventData::SandboxMode { mode, .. } = &notification.event.payload else { return };
                let Ok(mode) = SandboxMode::parse_str(mode) else { return };
                if let Some(calls) = event_state.calls.lock().get(notification.session.id()) {
                    for call in calls {
                        if call.mode.is_some_and(|call_mode| call_mode != mode) { call.cancel.cancel(); }
                    }
                }
            },
        );
        ctx.fiber().add_disposer(listener.clone());
        let dispose_state = Arc::clone(&state);
        let d_dispose = ctx.on_emit::<dsh_session::SessionDisposedEvent, _>(
            "session/disposed",
            move |ev| {
                dispose_state.calls.lock().remove(&ev.session_id);
                dispose_state.resets.lock().remove(&ev.session_id);
            },
        );
        ctx.fiber().add_disposer(d_dispose);
        if let Some(store) = ctx.get::<dsh_session::SessionStore>() {
            let pin_state = Arc::clone(&state);
            let d_pin = store.register_pin(
                "ptc-active",
                Arc::new(move |id| {
                    pin_state
                        .calls
                        .lock()
                        .get(id)
                        .is_some_and(|v| !v.is_empty())
                        || pin_state.resets.lock().contains_key(id)
                }),
            );
            ctx.fiber().add_disposer(d_pin);
        }
        let calls = Arc::new(Self { state, _event_listener: listener });
        let disposal_state = Arc::clone(&calls.state);
        ctx.fiber().add_disposer(Disposer::new(move || {
            let state = Arc::clone(&disposal_state);
            tokio::spawn(async move { CallsState::dispose(state).await });
        }));
        calls
    }

    pub async fn run<T, F, Fut>(
        &self,
        session_id: SessionId,
        parent_cancel: CancellationToken,
        mode: impl FnOnce() -> Option<SandboxMode>,
        run: F,
    ) -> Result<T, String>
    where
        F: FnOnce(CancellationToken, Option<SandboxMode>) -> Fut,
        Fut: Future<Output = Result<T, String>>,
    {
        let mut mode = Some(mode);
        let (call, combined, mode) = loop {
            let (reset, pending, ready) = {
                let resets = self.state.resets.lock();
                if let Some(reset) = resets.get(&session_id).cloned() {
                    (Some(reset), Vec::new(), None)
                } else {
                    let mut calls = self.state.calls.lock();
                    let pending = calls.get(&session_id).cloned().unwrap_or_default()
                        .into_iter().filter(|call| call.cancel.is_cancelled()).collect::<Vec<_>>();
                    if !pending.is_empty() {
                        (None, pending, None)
                    } else {
                        if parent_cancel.is_cancelled() { return Err("PTC call aborted".into()); }
                        if self.state.disposed.load(Ordering::Acquire) { return Err("PTC tool executor disposed".into()); }
                        let controller = CancellationToken::new();
                        let combined = controller.child_token();
                        let (done_tx, done) = watch::channel(false);
                        let snapshot = mode.take().expect("mode is resolved once")();
                        let call = Arc::new(TrackedCall { mode: snapshot, cancel: controller, done });
                        calls.entry(session_id.clone()).or_default().push(Arc::clone(&call));
                        (None, Vec::new(), Some((call, combined, snapshot, done_tx)))
                    }
                }
            };
            if let Some(reset) = reset {
                if let Err(error) = wait_reset(&reset).await {
                    return Err(format!("Program environment unavailable: {error}. Ask the host to reset it before running more code."));
                }
                continue;
            }
            if !pending.is_empty() {
                for call in pending { wait_call(&call).await; }
                continue;
            }
            let (call, combined, snapshot, done_tx) = ready.expect("admission is ready when no work is pending");
            let caller_watch = parent_cancel.clone();
            let controller_watch = call.cancel.clone();
            let bridge = tokio::spawn(async move {
                tokio::select! {
                    _ = caller_watch.cancelled() => controller_watch.cancel(),
                    _ = controller_watch.cancelled() => {},
                }
            });
            break (call, combined, (snapshot, bridge, done_tx));
        };
        let (mode, bridge, done_tx) = mode;
        let result = run(combined, mode).await;
        bridge.abort();
        let mut calls = self.state.calls.lock();
        if let Some(session_calls) = calls.get_mut(&session_id) {
            session_calls.retain(|current| !Arc::ptr_eq(current, &call));
            if session_calls.is_empty() { calls.remove(&session_id); }
        }
        let _ = done_tx.send(true);
        result
    }

    pub async fn reset<F, Fut>(
        &self,
        session_id: SessionId,
        release: F,
        notify: impl FnOnce() + Send + 'static,
    ) -> Result<(), String>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        if self.state.disposed.load(Ordering::Acquire) { return Err("PTC tool executor disposed".into()); }
        let reset = {
            let mut resets = self.state.resets.lock();
            if let Some(previous) = resets.get(&session_id)
                && !previous.settled.load(Ordering::Acquire) {
                Arc::clone(previous)
            } else {
                let (result_tx, result) = watch::channel(None);
                let reset = Arc::new(TrackedReset { settled: AtomicBool::new(false), result });
                resets.insert(session_id.clone(), Arc::clone(&reset));
                let calls = self.state.calls.lock().get(&session_id).cloned().unwrap_or_default();
                for call in &calls { call.cancel.cancel(); }
                let release_future = release();
                let drain_future = async move { for call in calls { wait_call(&call).await; } Ok::<(), String>(()) };
                let reset_clone = Arc::clone(&reset);
                let resets_state = Arc::clone(&self.state);
                let task_session = session_id.clone();
                tokio::spawn(async move {
                    let (released, drained) = tokio::join!(release_future, drain_future);
                    let result = released.and(drained).map(|()| notify());
                    reset_clone.settled.store(true, Ordering::Release);
                    if result.is_ok() { resets_state.resets.lock().remove(&task_session); }
                    let _ = result_tx.send(Some(result));
                });
                reset
            }
        };
        wait_reset(&reset).await
    }
}

impl CallsState {
    async fn dispose(state: Arc<Self>) {
        state.disposed.store(true, Ordering::Release);
        let calls = state.calls.lock().values().flatten().cloned().collect::<Vec<_>>();
        for call in &calls { call.cancel.cancel(); }
        let resets = state.resets.lock().values().cloned().collect::<Vec<_>>();
        for call in calls { wait_call(&call).await; }
        for reset in resets { let _ = wait_reset(&reset).await; }
    }
}

async fn wait_call(call: &TrackedCall) {
    let mut done = call.done.clone();
    while !*done.borrow() { if done.changed().await.is_err() { break; } }
}

async fn wait_reset(reset: &TrackedReset) -> Result<(), String> {
    let mut result = reset.result.clone();
    loop {
        if let Some(result) = result.borrow().clone() { return result; }
        if result.changed().await.is_err() { return Err("PTC reset task stopped".into()); }
    }
}

#[cfg(test)]
mod ptc_calls_tests {
    use super::*;
    use dsh_session::{SessionStore, SessionHeaderMeta};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn concurrent_resets_share_release_and_result() {
        let ctx = Context::root();
        let calls = PtcCalls::new(&ctx);
        let release_count = Arc::new(AtomicUsize::new(0));
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let count = Arc::clone(&release_count);
        let first_calls = Arc::clone(&calls);
        let first = tokio::spawn(async move {
            first_calls.reset(SessionId::new("shared-reset"), move || async move {
                count.fetch_add(1, Ordering::SeqCst);
                let _ = release_rx.await;
                Ok(())
            }, || {}).await
        });
        tokio::task::yield_now().await;
        let second_calls = Arc::clone(&calls);
        let second = tokio::spawn(async move {
            second_calls.reset(SessionId::new("shared-reset"), || async { Ok(()) }, || {}).await
        });
        tokio::task::yield_now().await;
        assert_eq!(release_count.load(Ordering::SeqCst), 1);
        release_tx.send(()).unwrap();
        assert_eq!(first.await.unwrap(), Ok(()));
        assert_eq!(second.await.unwrap(), Ok(()));
        assert_eq!(release_count.load(Ordering::SeqCst), 1);
        ctx.dispose();
    }

    #[tokio::test]
    async fn mode_change_cancels_defined_snapshot_but_not_undefined_snapshot() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let session = store.create(SessionId::new("mode-change"), SessionHeaderMeta::default()).unwrap();
        let calls = PtcCalls::new(&ctx);
        let defined_calls = Arc::clone(&calls);
        let defined_id = session.id().clone();
        let defined = tokio::spawn(async move {
            defined_calls.run(defined_id, CancellationToken::new(), || Some(SandboxMode::ReadOnly), |cancel, _| async move {
                cancel.cancelled().await;
                Err::<(), _>("cancelled".into())
            }).await
        });
        let undefined_calls = Arc::clone(&calls);
        let undefined_id = session.id().clone();
        let undefined = tokio::spawn(async move {
            undefined_calls.run(undefined_id, CancellationToken::new(), || None, |cancel, _| async move {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                Ok::<_, String>(cancel.is_cancelled())
            }).await
        });
        tokio::task::yield_now().await;
        session.append(SessionEventData::SandboxMode { mode: "workspace-write".into(), source: None }, None, None).unwrap();
        assert_eq!(defined.await.unwrap(), Err("cancelled".into()));
        assert_eq!(undefined.await.unwrap(), Ok(false));
        ctx.dispose();
    }

    #[tokio::test]
    async fn failed_reset_blocks_calls_until_a_later_reset_succeeds() {
        let ctx = Context::root();
        let calls = PtcCalls::new(&ctx);
        assert_eq!(calls.reset(SessionId::new("retry-reset"), || async { Err("release broke".into()) }, || {}).await, Err("release broke".into()));
        let unavailable = calls.run(SessionId::new("retry-reset"), CancellationToken::new(), || None, |_, _| async { Ok::<_, String>(()) }).await.unwrap_err();
        assert_eq!(unavailable, "Program environment unavailable: release broke. Ask the host to reset it before running more code.");
        calls.reset(SessionId::new("retry-reset"), || async { Ok(()) }, || {}).await.unwrap();
        assert_eq!(calls.run(SessionId::new("retry-reset"), CancellationToken::new(), || None, |_, _| async { Ok::<_, String>("ready") }).await.unwrap(), "ready");
        ctx.dispose();
    }

    #[tokio::test]
    async fn dispose_waits_for_in_flight_call_to_settle() {
        let ctx = Context::root();
        let calls = PtcCalls::new(&ctx);
        let (started_tx, started_rx) = oneshot::channel();
        let (finish_tx, finish_rx) = oneshot::channel::<()>();
        let running_calls = Arc::clone(&calls);
        let running = tokio::spawn(async move {
            running_calls.run(SessionId::new("dispose-wait"), CancellationToken::new(), || None, move |_, _| async move {
                let _ = started_tx.send(());
                let _ = finish_rx.await;
                Ok::<_, String>(())
            }).await
        });
        started_rx.await.unwrap();
        let disposal = tokio::spawn(CallsState::dispose(Arc::clone(&calls.state)));
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20), async {
            while !disposal.is_finished() { tokio::task::yield_now().await; }
        }).await.is_err());
        finish_tx.send(()).unwrap();
        assert_eq!(running.await.unwrap(), Ok(()));
        disposal.await.unwrap();
        ctx.dispose();
    }
}

pub struct StartLog {
    pub session: Arc<Session>,
    pub data: Value,
}

pub struct SettleLog {
    pub session: Option<Arc<Session>>,
    pub ctx: Context,
    pub parent_call_id: String,
    pub root_call_id: String,
    pub name: String,
    pub arguments: Value,
    pub images: Arc<Mutex<Vec<ContentBlock>>>,
}

struct Task {
    id: usize,
    exec: ToolExecution,
    start: Option<StartLog>,
    settle: Option<SettleLog>,
    respond: oneshot::Sender<Result<Value, String>>,
}

#[derive(Default)]
struct State {
    queue: VecDeque<Task>,
    next_id: usize,
    running_parallel: usize,
    exclusive_running: bool,
    closed: bool,
    next_commit: usize,
}

struct Inner {
    tools: Arc<ToolsService>,
    max_parallel: usize,
    state: Mutex<State>,
    notify: Arc<Notify>,
}

fn substitute_image_entries(
    value: &Value,
    refs: &std::collections::HashMap<String, Value>,
    matched: &mut HashSet<String>,
) -> Value {
    if let Some(object) = value.as_object() {
        if object.get("type").and_then(Value::as_str) == Some("image")
            && let Some(attachment) = object.get("attachment").and_then(Value::as_object)
            && let Some(id) = attachment.get("attachmentId").and_then(Value::as_str)
            && let Some(reference) = refs.get(id)
        {
            matched.insert(id.to_string());
            return json!({ "__dshPtcImage": true, "attachment": reference });
        }
        return Value::Object(
            object
                .iter()
                .map(|(key, item)| (key.clone(), substitute_image_entries(item, refs, matched)))
                .collect(),
        );
    }
    if let Some(items) = value.as_array() {
        return Value::Array(
            items
                .iter()
                .map(|item| substitute_image_entries(item, refs, matched))
                .collect(),
        );
    }
    value.clone()
}

type Commit = (
    usize,
    PreparedTool,
    ToolExecutionResult,
    ToolExecutionMode,
    Option<SettleLog>,
    oneshot::Sender<Result<Value, String>>,
);

pub struct StagedScheduler {
    inner: Arc<Inner>,
    driver: Mutex<Option<JoinHandle<()>>>,
}

impl StagedScheduler {
    pub fn new(
        tools: Arc<ToolsService>,
        max_parallel: usize,
        cancel: CancellationToken,
    ) -> Arc<Self> {
        let inner = Arc::new(Inner {
            tools,
            max_parallel: max_parallel.max(1),
            state: Mutex::new(State::default()),
            notify: Arc::new(Notify::new()),
        });
        let driver_inner = Arc::clone(&inner);
        let driver = tokio::spawn(async move {
            driver_inner.run().await;
        });
        let scheduler = Arc::new(Self {
            inner: Arc::clone(&inner),
            driver: Mutex::new(Some(driver)),
        });
        let cancel_inner = Arc::clone(&inner);
        tokio::spawn(async move {
            cancel.cancelled().await;
            cancel_inner.abort();
        });
        scheduler
    }

    pub async fn submit(
        &self,
        exec: ToolExecution,
        start: Option<StartLog>,
        settle: Option<SettleLog>,
    ) -> Result<Value, String> {
        let (tx, rx) = oneshot::channel();
        {
            let mut state = self.inner.state.lock();
            if state.closed {
                return Err("PTC subcall scheduler closed".into());
            }
            let id = state.next_id;
            state.next_id += 1;
            state.queue.push_back(Task {
                id,
                exec,
                start,
                settle,
                respond: tx,
            });
        }
        self.inner.notify.notify_one();
        rx.await
            .map_err(|_| "PTC subcall scheduler dropped".to_string())?
    }

    pub async fn finish(&self) {
        {
            let mut state = self.inner.state.lock();
            state.closed = true;
            while let Some(task) = state.queue.pop_front() {
                let _ = task
                    .respond
                    .send(Err("PTC execution finished before dispatch".into()));
            }
        }
        self.inner.notify.notify_waiters();
        let driver = self.driver.lock().take();
        if let Some(driver) = driver {
            let _ = driver.await;
        }
    }
}

impl Inner {
    fn abort(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        while let Some(task) = state.queue.pop_front() {
            let _ = task.respond.send(Err("PTC execution cancelled".into()));
        }
        drop(state);
        self.notify.notify_waiters();
    }

    async fn launch_one(&self, tx: &mpsc::UnboundedSender<Commit>) -> bool {
        let selected = {
            let mut state = self.state.lock();
            if state.closed || state.exclusive_running {
                return false;
            }
            let Some(task) = state.queue.front() else {
                return false;
            };
            let mode = self
                .tools
                .execution_mode(&task.exec.name, &task.exec.arguments);
            match mode {
                ToolExecutionMode::Exclusive if state.running_parallel > 0 => return false,
                ToolExecutionMode::Parallel if state.running_parallel >= self.max_parallel => {
                    return false;
                }
                _ => {}
            }
            let task = state.queue.pop_front().unwrap();
            match mode {
                ToolExecutionMode::Exclusive => state.exclusive_running = true,
                ToolExecutionMode::Parallel => state.running_parallel += 1,
            }
            (task, mode)
        };
        let (task, mode) = selected;
        if let Some(start) = &task.start {
            let _ = start.session.append(
                SessionEventData::KnownOpaque {
                    event_type: "tool/ptc-dispatch-start".into(),
                    data: start.data.clone(),
                },
                None,
                None,
            );
        }
        let prepared = self.tools.prepare(task.exec).await;
        let tools = Arc::clone(&self.tools);
        let tx = tx.clone();
        tokio::spawn(async move {
            let raw = tools.dispatch(&prepared).await;
            let _ = tx.send((task.id, prepared, raw, mode, task.settle, task.respond));
        });
        true
    }

    async fn settle_commit(&self, commit: Commit) {
        let (id, prepared, raw, mode, settle, respond) = commit;
        let (result, structured_value) = self.tools.settle_with_value(prepared, raw).await;
        let response = if let Some(settle) = settle {
            let txt = extract_text_content(&result.content, "\n", true);
            let mut program_value = structured_value;
            let image_blocks = result
                .content
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::Image { attachment, .. } => Some(attachment.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let direct_image = !result.is_error
                && image_blocks.len() == 1
                && matches!(settle.name.as_str(), "read_image" | "cua");
            let mut substituted = direct_image;
            if direct_image {
                program_value =
                    Some(json!({ "__dshPtcImage": true, "attachment": image_blocks[0] }));
            } else if !result.is_error && !image_blocks.is_empty() {
                let refs = image_blocks
                    .iter()
                    .filter_map(|attachment| {
                        attachment
                            .get("attachmentId")
                            .and_then(Value::as_str)
                            .map(|id| (id.to_string(), attachment.clone()))
                    })
                    .collect::<HashMap<_, _>>();
                let mut matched = HashSet::new();
                let candidate = program_value
                    .clone()
                    .or_else(|| serde_json::from_str::<Value>(&txt).ok());
                if let Some(value) = candidate {
                    let value = substitute_image_entries(&value, &refs, &mut matched);
                    if refs.len() == matched.len() {
                        program_value = Some(value);
                        substituted = true;
                    }
                }
            }
            if !substituted {
                for attachment in &image_blocks {
                    settle.images.lock().push(ContentBlock::Image {
                        attachment: attachment.clone(),
                        offloaded: None,
                    });
                }
            }
            let mut dispatch = json!({
                "rootCallId": settle.root_call_id,
                "parentCallId": settle.parent_call_id,
                "subCallId": result.call_id.as_str(),
                "name": settle.name,
                "arguments": settle.arguments,
                "isError": result.is_error,
                "content": result.content,
            });
            if let Some(meta) = &result.meta {
                dispatch["meta"] = meta.clone();
            }
            if result.is_error
                && let Some(code) = result.meta.as_ref().and_then(|meta| meta.get("code"))
            {
                dispatch["error"] = json!({ "code": code });
            }
            let original = dispatch["content"].clone();
            let shaped = settle
                .ctx
                .waterfall::<Value, Vec<ContentBlock>, _>(
                    "tools/ptc-dispatch-log",
                    dispatch.clone(),
                    |_| {
                        Box::pin(async move {
                            serde_json::from_value::<Vec<ContentBlock>>(original)
                                .unwrap_or_default()
                        })
                    },
                )
                .await;
            dispatch["content"] = serde_json::to_value(shaped).unwrap_or(Value::Array(Vec::new()));
            if let Some(session) = settle.session {
                let _ = session.append(
                    SessionEventData::KnownOpaque {
                        event_type: "tool/ptc-dispatch".into(),
                        data: dispatch,
                    },
                    None,
                    None,
                );
            }
            if result.is_error {
                Err(txt)
            } else if let Some(value) = program_value {
                Ok(value)
            } else {
                Ok(Value::String(txt))
            }
        } else if result.is_error {
            Err(extract_text_content(&result.content, "\n", true))
        } else {
            Ok(Value::String(extract_text_content(
                &result.content,
                "\n",
                true,
            )))
        };
        {
            let mut state = self.state.lock();
            match mode {
                ToolExecutionMode::Exclusive => state.exclusive_running = false,
                ToolExecutionMode::Parallel => {
                    state.running_parallel = state.running_parallel.saturating_sub(1)
                }
            }
            debug_assert_eq!(id, state.next_commit);
            state.next_commit += 1;
        }
        let _ = respond.send(response);
        self.notify.notify_waiters();
    }

    async fn run(&self) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut completed: BTreeMap<usize, Commit> = BTreeMap::new();
        loop {
            while self.launch_one(&tx).await {}
            {
                let state = self.state.lock();
                if state.closed
                    && state.queue.is_empty()
                    && state.running_parallel == 0
                    && !state.exclusive_running
                {
                    break;
                }
            }
            let notified = self.notify.clone().notified_owned();
            tokio::select! {
                committed = rx.recv() => {
                    if let Some(commit) = committed {
                        let id = commit.0;
                        completed.insert(id, commit);
                    }
                }
                _ = notified => {}
            }
            loop {
                let next = self.state.lock().next_commit;
                let Some(commit) = completed.remove(&next) else {
                    break;
                };
                self.settle_commit(commit).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_llm::ToolSchema;
    use dsh_util::{SessionId, ToolCallId};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Mutex as AsyncMutex;

    struct StructuredImageTool {
        reference: Value,
        value: Value,
    }

    impl dsh_tools::ToolDefinition for StructuredImageTool {
        fn schema(&self) -> ToolSchema {
            ToolSchema {
                output: None,
                defer_loading: None,
                name: "structured_image".into(),
                description: "structured image".into(),
                parameters: json!({ "type": "object" }),
            }
        }

        fn execute<'a>(
            &'a self,
            exec: &'a ToolExecution,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ToolExecutionResult> + Send + 'a>>
        {
            Box::pin(async move {
                ToolExecutionResult {
                    call_id: exec.call_id.clone(),
                    content: vec![
                        ContentBlock::Text {
                            text: "opaque".into(),
                        },
                        ContentBlock::Image {
                            attachment: self.reference.clone(),
                            offloaded: None,
                        },
                    ],
                    is_error: false,
                    meta: None,
                    ..ToolExecutionResult::default()
                }
            })
        }

        fn result_value(&self, _result: &ToolExecutionResult) -> Option<Value> {
            Some(self.value.clone())
        }
    }

    struct TrackedTool {
        name: &'static str,
        safe: bool,
        active: Arc<AtomicUsize>,
        max_active: Arc<AtomicUsize>,
        log: Arc<AsyncMutex<Vec<String>>>,
    }

    impl dsh_tools::ToolDefinition for TrackedTool {
        fn schema(&self) -> ToolSchema {
            ToolSchema {
                output: None,
                defer_loading: None,
                name: self.name.into(),
                description: "tracked".into(),
                parameters: json!({ "type": "object" }),
            }
        }

        fn is_concurrency_safe(&self, _args: &Value) -> Option<bool> {
            Some(self.safe)
        }

        fn execute<'a>(
            &'a self,
            exec: &'a ToolExecution,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ToolExecutionResult> + Send + 'a>>
        {
            Box::pin(async move {
                let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
                self.max_active.fetch_max(active, Ordering::SeqCst);
                self.log.lock().await.push(format!("start:{}", self.name));
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                self.log.lock().await.push(format!("end:{}", self.name));
                self.active.fetch_sub(1, Ordering::SeqCst);
                ToolExecutionResult::ok_text(exec.call_id.clone(), self.name)
            })
        }
    }

    fn exec(name: &str, id: &str) -> ToolExecution {
        ToolExecution {
            call_id: ToolCallId::new(id),
            name: name.into(),
            raw_arguments: "{}".into(),
            arguments: json!({}),
            session_id: SessionId::new("scheduler-test"),
            scope: None,
            cancel: CancellationToken::new(),
            model_provider: None,
            model_name: None,
        }
    }

    #[test]
    fn nested_image_entries_become_program_markers_without_deferral() {
        let reference = json!({ "attachmentId": "image-1", "mimeType": "image/png" });
        let value = json!({ "items": [{ "type": "image", "attachment": reference }] });
        let refs = HashMap::from([("image-1".to_string(), reference.clone())]);
        let mut matched = HashSet::new();
        let output = substitute_image_entries(&value, &refs, &mut matched);
        assert_eq!(matched, HashSet::from(["image-1".to_string()]));
        assert_eq!(output["items"][0]["__dshPtcImage"], true);
        assert_eq!(output["items"][0]["attachment"], reference);
    }

    #[tokio::test]
    async fn standalone_structured_value_substitutes_images_without_deferral() {
        let ctx = Context::root();
        let tools = ToolsService::new(ctx.clone());
        let reference = json!({ "attachmentId": "image-1", "mimeType": "image/png" });
        let value = json!({ "items": [{ "type": "image", "attachment": reference }] });
        tools.register(Arc::new(StructuredImageTool {
            reference: reference.clone(),
            value: value.clone(),
        }));
        let scheduler = StagedScheduler::new(tools, 2, CancellationToken::new());
        let images = Arc::new(Mutex::new(Vec::new()));
        let settle = Some(SettleLog {
            session: None,
            ctx,
            parent_call_id: "root".into(),
            root_call_id: "root".into(),
            name: "structured_image".into(),
            arguments: json!({}),
            images: Arc::clone(&images),
        });
        let output = scheduler
            .submit(exec("structured_image", "structured-1"), None, settle)
            .await
            .unwrap();
        scheduler.finish().await;
        assert!(
            output
                .as_str()
                .is_some_and(|text| text.contains("__dshPtcImage"))
                || output.to_string().contains("__dshPtcImage")
        );
        assert!(images.lock().is_empty());
    }

    #[tokio::test]
    async fn parallel_pool_drains_before_exclusive_barrier_and_commits_in_order() {
        let ctx = Context::root();
        let tools = ToolsService::new(ctx);
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let log = Arc::new(AsyncMutex::new(Vec::new()));
        for (name, safe) in [
            ("read1", true),
            ("read2", true),
            ("write", false),
            ("read3", true),
        ] {
            tools.register(Arc::new(TrackedTool {
                name,
                safe,
                active: Arc::clone(&active),
                max_active: Arc::clone(&max_active),
                log: Arc::clone(&log),
            }));
        }
        let scheduler = StagedScheduler::new(tools, 2, CancellationToken::new());
        let (a, b, c, d) = tokio::join!(
            scheduler.submit(exec("read1", "1"), None, None),
            scheduler.submit(exec("read2", "2"), None, None),
            scheduler.submit(exec("write", "3"), None, None),
            scheduler.submit(exec("read3", "4"), None, None),
        );
        assert!(a.is_ok() && b.is_ok() && c.is_ok() && d.is_ok());
        scheduler.finish().await;
        assert_eq!(max_active.load(Ordering::SeqCst), 2);
        let log = log.lock().await;
        let pos = |name: &str| log.iter().position(|entry| entry == name).unwrap();
        assert!(pos("end:read1") < pos("start:write"));
        assert!(pos("end:read2") < pos("start:write"));
        assert!(pos("end:write") < pos("start:read3"));
    }
}
