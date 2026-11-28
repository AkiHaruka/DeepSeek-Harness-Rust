#![forbid(unsafe_code)]
//! Forge hosting abstraction (`ForgeProvider`, `gh`/`glab`), batched `brief`/`snapshot`
//! poll scheduling (max 1 in-flight per forge/kind), backoff, `expectingUntil` burst window,
//! and `"forge-session/binding"` + `"forge/review-changed"` session persistence events.

use std::collections::{HashMap, HashSet};
use std::process::Stdio;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_session::{SessionEventData, SessionStore};
use dsh_util::SessionId;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::process::Command;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeRequestRef {
    pub forge_id: String,
    pub host: String,
    pub repo: String,
    pub number: u64,
}

impl ChangeRequestRef {
    pub fn key(&self) -> String {
        format!("{}:{}/{}#{}", self.forge_id, self.host, self.repo, self.number)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ChangeRequestState {
    Open,
    Closed,
    Merged,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Mergeability {
    Mergeable,
    Conflicting,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ChecksRollup {
    Pending,
    Success,
    Failure,
    Neutral,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeRequestBrief {
    pub reference: ChangeRequestRef,
    pub url: String,
    pub title: String,
    pub state: ChangeRequestState,
    pub mergeability: Mergeability,
    pub checks_rollup: ChecksRollup,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeRequestSnapshot {
    pub brief: ChangeRequestBrief,
    pub review_threads_count: usize,
    pub commits_count: usize,
    pub truncated_reviews: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollIntervals {
    pub active_interval_ms: u64,
    pub idle_interval_ms: u64,
    pub max_backoff_ms: u64,
}

impl Default for PollIntervals {
    fn default() -> Self {
        Self {
            active_interval_ms: 5_000,
            idle_interval_ms: 30_000,
            max_backoff_ms: 300_000,
        }
    }
}

pub fn next_poll_delay(
    brief: &ChangeRequestBrief,
    intervals: PollIntervals,
    unknown_before: bool,
    expecting_until_ms: Option<u64>,
    now_ms: u64,
) -> Option<u64> {
    if brief.state == ChangeRequestState::Merged {
        return None;
    }
    if brief.state == ChangeRequestState::Closed {
        return Some(intervals.idle_interval_ms);
    }
    let expecting = expecting_until_ms.is_some_and(|u| now_ms < u);
    let computing = brief.mergeability == Mergeability::Unknown && !unknown_before;
    if expecting || brief.checks_rollup == ChecksRollup::Pending || computing {
        Some(intervals.active_interval_ms)
    } else {
        Some(intervals.idle_interval_ms)
    }
}

pub fn backoff_delay(failures: u32, intervals: PollIntervals) -> u64 {
    let shift = failures.min(16);
    intervals
        .active_interval_ms
        .saturating_mul(1u64 << shift)
        .min(intervals.max_backoff_ms)
}

pub trait ForgeProvider: Send + Sync + 'static {
    fn id(&self) -> &str;
    fn hosts(&self) -> &[String];
    fn fetch_briefs<'a>(
        &'a self,
        refs: &'a [ChangeRequestRef],
    ) -> BoxFuture<'a, anyhow::Result<Vec<ChangeRequestBrief>>>;
    fn fetch_snapshots<'a>(
        &'a self,
        refs: &'a [ChangeRequestRef],
    ) -> BoxFuture<'a, anyhow::Result<Vec<ChangeRequestSnapshot>>>;
}

pub struct GhCliProvider {
    pub gh_command: String,
    pub hosts: Vec<String>,
}

impl ForgeProvider for GhCliProvider {
    fn id(&self) -> &str {
        "github"
    }
    fn hosts(&self) -> &[String] {
        &self.hosts
    }
    fn fetch_briefs<'a>(
        &'a self,
        refs: &'a [ChangeRequestRef],
    ) -> BoxFuture<'a, anyhow::Result<Vec<ChangeRequestBrief>>> {
        Box::pin(async move {
            let mut out = Vec::with_capacity(refs.len());
            for r in refs {
                let num_s = r.number.to_string();
                let res = Command::new(&self.gh_command)
                    .args([
                        "pr",
                        "view",
                        &num_s,
                        "-R",
                        &r.repo,
                        "--json",
                        "url,title,state,mergeable,statusCheckRollup",
                    ])
                    .stdin(Stdio::null())
                    .output()
                    .await?;
                if !res.status.success() {
                    anyhow::bail!(
                        "gh pr view failed: {}",
                        String::from_utf8_lossy(&res.stderr).trim()
                    );
                }
                let val: Value = serde_json::from_slice(&res.stdout)?;
                let state = match val.get("state").and_then(|v| v.as_str()) {
                    Some("MERGED") => ChangeRequestState::Merged,
                    Some("CLOSED") => ChangeRequestState::Closed,
                    _ => ChangeRequestState::Open,
                };
                let mergeability = match val.get("mergeable").and_then(|v| v.as_str()) {
                    Some("MERGEABLE") => Mergeability::Mergeable,
                    Some("CONFLICTING") => Mergeability::Conflicting,
                    _ => Mergeability::Unknown,
                };
                out.push(ChangeRequestBrief {
                    reference: r.clone(),
                    url: val
                        .get("url")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string(),
                    title: val
                        .get("title")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string(),
                    state,
                    mergeability,
                    checks_rollup: ChecksRollup::Neutral,
                });
            }
            Ok(out)
        })
    }

    fn fetch_snapshots<'a>(
        &'a self,
        refs: &'a [ChangeRequestRef],
    ) -> BoxFuture<'a, anyhow::Result<Vec<ChangeRequestSnapshot>>> {
        Box::pin(async move {
            let briefs = self.fetch_briefs(refs).await?;
            Ok(briefs
                .into_iter()
                .map(|brief| ChangeRequestSnapshot {
                    brief,
                    review_threads_count: 0,
                    commits_count: 0,
                    truncated_reviews: false,
                })
                .collect())
        })
    }
}

pub struct GlabCliProvider {
    pub glab_command: String,
    pub hosts: Vec<String>,
}

impl ForgeProvider for GlabCliProvider {
    fn id(&self) -> &str {
        "gitlab"
    }
    fn hosts(&self) -> &[String] {
        &self.hosts
    }
    fn fetch_briefs<'a>(
        &'a self,
        refs: &'a [ChangeRequestRef],
    ) -> BoxFuture<'a, anyhow::Result<Vec<ChangeRequestBrief>>> {
        Box::pin(async move {
            let mut out = Vec::with_capacity(refs.len());
            for r in refs {
                let num_s = r.number.to_string();
                let res = Command::new(&self.glab_command)
                    .args(["mr", "view", &num_s, "-R", &r.repo, "-F", "json"])
                    .stdin(Stdio::null())
                    .output()
                    .await?;
                if !res.status.success() {
                    anyhow::bail!(
                        "glab mr view failed: {}",
                        String::from_utf8_lossy(&res.stderr).trim()
                    );
                }
                let val: Value = serde_json::from_slice(&res.stdout)?;
                let state = match val.get("state").and_then(|v| v.as_str()) {
                    Some("merged") => ChangeRequestState::Merged,
                    Some("closed") => ChangeRequestState::Closed,
                    _ => ChangeRequestState::Open,
                };
                out.push(ChangeRequestBrief {
                    reference: r.clone(),
                    url: val
                        .get("web_url")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string(),
                    title: val
                        .get("title")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string(),
                    state,
                    mergeability: Mergeability::Unknown,
                    checks_rollup: ChecksRollup::Neutral,
                });
            }
            Ok(out)
        })
    }

    fn fetch_snapshots<'a>(
        &'a self,
        refs: &'a [ChangeRequestRef],
    ) -> BoxFuture<'a, anyhow::Result<Vec<ChangeRequestSnapshot>>> {
        Box::pin(async move {
            let briefs = self.fetch_briefs(refs).await?;
            Ok(briefs
                .into_iter()
                .map(|brief| ChangeRequestSnapshot {
                    brief,
                    review_threads_count: 0,
                    commits_count: 0,
                    truncated_reviews: false,
                })
                .collect())
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WatchKind {
    Brief,
    Snapshot,
}

#[derive(Default)]
struct WatchLaneState {
    in_flight: HashSet<(String, WatchKind)>,
    consecutive_failures: HashMap<(String, WatchKind), u32>,
    expecting_until_ms: HashMap<String, u64>,
    cached_briefs: HashMap<String, ChangeRequestBrief>,
    cached_snapshots: HashMap<String, ChangeRequestSnapshot>,
    unknown_before: HashMap<String, bool>,
}

pub struct ForgeService {
    providers: RwLock<HashMap<String, Arc<dyn ForgeProvider>>>,
    lanes: RwLock<WatchLaneState>,
    intervals: PollIntervals,
}

impl ForgeService {
    pub fn new(intervals: PollIntervals) -> Arc<Self> {
        Arc::new(Self {
            providers: RwLock::new(HashMap::new()),
            lanes: RwLock::new(WatchLaneState::default()),
            intervals,
        })
    }

    pub fn register_provider(&self, provider: Arc<dyn ForgeProvider>) {
        self.providers
            .write()
            .insert(provider.id().to_string(), provider);
    }

    pub fn mark_expecting(&self, change_request_key: &str, duration_ms: u64) {
        let deadline = dsh_util::now_millis().saturating_add(duration_ms);
        self.lanes
            .write()
            .expecting_until_ms
            .insert(change_request_key.to_string(), deadline);
    }

    /// Execute at most 1 in-flight poll for `(forge_id, kind)`. Concurrent callers while an
    /// identical `(forge_id, kind)` poll is active receive cached state / `Ok(false)` without spawning
    /// duplicate CLI queries.
    pub async fn poll_once(
        &self,
        forge_id: &str,
        kind: WatchKind,
        refs: &[ChangeRequestRef],
    ) -> anyhow::Result<(bool, Option<u64>)> {
        let provider = self
            .providers
            .read()
            .get(forge_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("unknown forge provider {forge_id:?}"))?;

        let lane_key = (forge_id.to_string(), kind);
        {
            let mut guard = self.lanes.write();
            if guard.in_flight.contains(&lane_key) {
                return Ok((false, None));
            }
            guard.in_flight.insert(lane_key.clone());
        }

        let res: anyhow::Result<Option<u64>> = async {
            let now = dsh_util::now_millis();
            match kind {
                WatchKind::Brief => {
                    let briefs = provider.fetch_briefs(refs).await?;
                    let mut guard = self.lanes.write();
                    guard.consecutive_failures.insert(lane_key.clone(), 0);
                    let mut next_ms: Option<u64> = None;
                    for b in briefs {
                        let key = b.reference.key();
                        let unk_before = guard.unknown_before.get(&key).copied().unwrap_or(false);
                        guard
                            .unknown_before
                            .insert(key.clone(), b.mergeability == Mergeability::Unknown);
                        let exp = guard.expecting_until_ms.get(&key).copied();
                        if let Some(d) = next_poll_delay(&b, self.intervals, unk_before, exp, now) {
                            next_ms = Some(next_ms.map_or(d, |cur| cur.min(d)));
                        }
                        guard.cached_briefs.insert(key, b);
                    }
                    Ok(next_ms)
                }
                WatchKind::Snapshot => {
                    let snaps = provider.fetch_snapshots(refs).await?;
                    let mut guard = self.lanes.write();
                    guard.consecutive_failures.insert(lane_key.clone(), 0);
                    let mut next_ms: Option<u64> = None;
                    for s in snaps {
                        let key = s.brief.reference.key();
                        let unk_before = guard.unknown_before.get(&key).copied().unwrap_or(false);
                        guard
                            .unknown_before
                            .insert(key.clone(), s.brief.mergeability == Mergeability::Unknown);
                        let exp = guard.expecting_until_ms.get(&key).copied();
                        if let Some(d) =
                            next_poll_delay(&s.brief, self.intervals, unk_before, exp, now)
                        {
                            next_ms = Some(next_ms.map_or(d, |cur| cur.min(d)));
                        }
                        guard.cached_briefs.insert(key.clone(), s.brief.clone());
                        guard.cached_snapshots.insert(key, s);
                    }
                    Ok(next_ms)
                }
            }
        }
        .await;

        let mut guard = self.lanes.write();
        guard.in_flight.remove(&lane_key);
        match res {
            Ok(delay) => Ok((true, delay)),
            Err(err) => {
                let fails = guard
                    .consecutive_failures
                    .entry(lane_key)
                    .and_modify(|c| *c = c.saturating_add(1))
                    .or_insert(1);
                let _backoff = backoff_delay(*fails - 1, self.intervals);
                Err(err)
            }
        }
    }

    pub fn cached_brief(&self, key: &str) -> Option<ChangeRequestBrief> {
        self.lanes.read().cached_briefs.get(key).cloned()
    }

    pub fn cached_snapshot(&self, key: &str) -> Option<ChangeRequestSnapshot> {
        self.lanes.read().cached_snapshots.get(key).cloned()
    }

    pub fn next_backoff_ms(&self, forge_id: &str, kind: WatchKind) -> u64 {
        let fails = self
            .lanes
            .read()
            .consecutive_failures
            .get(&(forge_id.to_string(), kind))
            .copied()
            .unwrap_or(0);
        if fails == 0 {
            self.intervals.active_interval_ms
        } else {
            backoff_delay(fails - 1, self.intervals)
        }
    }
}

pub struct ForgeSessionService {
    ctx: Context,
    forge: Arc<ForgeService>,
    bindings: RwLock<HashMap<SessionId, Vec<ChangeRequestRef>>>,
}

impl ForgeSessionService {
    pub fn new(ctx: Context, forge: Arc<ForgeService>) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            forge,
            bindings: RwLock::new(HashMap::new()),
        })
    }

    pub fn bind_change_request(&self, session_id: &SessionId, r: ChangeRequestRef, action: &str) {
        self.bindings
            .write()
            .entry(session_id.clone())
            .or_default()
            .push(r.clone());
        if let Some(store) = self.ctx.get::<SessionStore>()
            && let Some(sess) = store.get(session_id)
        {
            let _ = sess.append(
                SessionEventData::KnownOpaque {
                    event_type: "forge-session/binding".to_string(),
                    data: json!({
                        "action": action,
                        "key": r.key(),
                        "forgeId": r.forge_id,
                        "host": r.host,
                        "repo": r.repo,
                        "number": r.number,
                    }),
                },
                None,
                None,
            );
        }
    }

    pub fn record_review_changed(&self, session_id: &SessionId, r: &ChangeRequestRef, summary: Value) {
        self.forge.mark_expecting(&r.key(), 30_000);
        if let Some(store) = self.ctx.get::<SessionStore>()
            && let Some(sess) = store.get(session_id)
        {
            let _ = sess.append(
                SessionEventData::KnownOpaque {
                    event_type: "forge/review-changed".to_string(),
                    data: json!({
                        "key": r.key(),
                        "summary": summary,
                    }),
                },
                None,
                None,
            );
        }
    }

    pub fn bindings_for(&self, session_id: &SessionId) -> Vec<ChangeRequestRef> {
        self.bindings
            .read()
            .get(session_id)
            .cloned()
            .unwrap_or_default()
    }
}

pub struct ForgePlugin;
impl Plugin for ForgePlugin {
    fn name(&self) -> &'static str {
        "forge"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let svc = ForgeService::new(PollIntervals::default());
            ctx.provide_named("forge", svc);
            Ok(())
        })
    }
}

pub struct ForgeGithubPlugin;
impl Plugin for ForgeGithubPlugin {
    fn name(&self) -> &'static str {
        "forge-github"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["forge"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let forge = ctx
                .get::<ForgeService>()
                .ok_or_else(|| anyhow::anyhow!("ForgeService unavailable"))?;
            let gh_command = config
                .get("ghCommand")
                .and_then(|v| v.as_str())
                .unwrap_or("gh")
                .to_string();
            let hosts = config
                .get("hosts")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(ToString::to_string))
                        .collect()
                })
                .filter(|v: &Vec<String>| !v.is_empty())
                .unwrap_or_else(|| vec!["github.com".to_string()]);
            forge.register_provider(Arc::new(GhCliProvider { gh_command, hosts }));
            ctx.fiber().add_disposer(Disposer::new(|| {}));
            Ok(())
        })
    }
}

pub struct ForgeGitlabPlugin;
impl Plugin for ForgeGitlabPlugin {
    fn name(&self) -> &'static str {
        "forge-gitlab"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["forge"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let forge = ctx
                .get::<ForgeService>()
                .ok_or_else(|| anyhow::anyhow!("ForgeService unavailable"))?;
            let glab_command = config
                .get("glabCommand")
                .and_then(|v| v.as_str())
                .unwrap_or("glab")
                .to_string();
            let hosts = config
                .get("hosts")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(ToString::to_string))
                        .collect()
                })
                .filter(|v: &Vec<String>| !v.is_empty())
                .unwrap_or_else(|| vec!["gitlab.com".to_string()]);
            forge.register_provider(Arc::new(GlabCliProvider { glab_command, hosts }));
            Ok(())
        })
    }
}

pub struct ForgeSessionPlugin;
impl Plugin for ForgeSessionPlugin {
    fn name(&self) -> &'static str {
        "forge-session"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["forge", "sessions"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let forge = ctx
                .get::<ForgeService>()
                .ok_or_else(|| anyhow::anyhow!("ForgeService unavailable"))?;
            let svc = ForgeSessionService::new(ctx.clone(), forge);
            ctx.provide_named("forgeSession", svc);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_session::{SessionHeaderMeta, SessionPlugin};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::time::{Duration, sleep};

    struct MockForge {
        brief_calls: AtomicUsize,
        fail_next: parking_lot::Mutex<bool>,
    }

    impl ForgeProvider for MockForge {
        fn id(&self) -> &str {
            "mock"
        }
        fn hosts(&self) -> &[String] {
            &[]
        }
        fn fetch_briefs<'a>(
            &'a self,
            refs: &'a [ChangeRequestRef],
        ) -> BoxFuture<'a, anyhow::Result<Vec<ChangeRequestBrief>>> {
            Box::pin(async move {
                self.brief_calls.fetch_add(1, Ordering::SeqCst);
                sleep(Duration::from_millis(40)).await;
                if *self.fail_next.lock() {
                    anyhow::bail!("simulated rate limit");
                }
                Ok(refs
                    .iter()
                    .map(|r| ChangeRequestBrief {
                        reference: r.clone(),
                        url: format!("https://example.com/{}/pull/{}", r.repo, r.number),
                        title: "Mock PR".into(),
                        state: ChangeRequestState::Open,
                        mergeability: Mergeability::Mergeable,
                        checks_rollup: ChecksRollup::Pending,
                    })
                    .collect())
            })
        }
        fn fetch_snapshots<'a>(
            &'a self,
            refs: &'a [ChangeRequestRef],
        ) -> BoxFuture<'a, anyhow::Result<Vec<ChangeRequestSnapshot>>> {
            Box::pin(async move {
                Ok(refs
                    .iter()
                    .map(|r| ChangeRequestSnapshot {
                        brief: ChangeRequestBrief {
                            reference: r.clone(),
                            url: format!("https://example.com/{}/pull/{}", r.repo, r.number),
                            title: "Mock PR".into(),
                            state: ChangeRequestState::Merged,
                            mergeability: Mergeability::Mergeable,
                            checks_rollup: ChecksRollup::Success,
                        },
                        review_threads_count: 3,
                        commits_count: 2,
                        truncated_reviews: false,
                    })
                    .collect())
            })
        }
    }

    #[tokio::test]
    async fn forge_caps_in_flight_polls_backs_off_and_records_session_binding() {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        ForgePlugin.apply(&ctx, Value::Null).await.unwrap();
        ForgeSessionPlugin.apply(&ctx, Value::Null).await.unwrap();

        let forge = ctx.get::<ForgeService>().unwrap();
        let mock = Arc::new(MockForge {
            brief_calls: AtomicUsize::new(0),
            fail_next: parking_lot::Mutex::new(false),
        });
        forge.register_provider(mock.clone());

        let r = ChangeRequestRef {
            forge_id: "mock".into(),
            host: "example.com".into(),
            repo: "org/repo".into(),
            number: 42,
        };
        let slice = vec![r.clone()];

        // Fire two simultaneous brief polls -> only 1 executes in-flight!
        let (res1, res2) = tokio::join!(
            forge.poll_once("mock", WatchKind::Brief, &slice),
            forge.poll_once("mock", WatchKind::Brief, &slice),
        );
        let ran_count = usize::from(res1.unwrap().0) + usize::from(res2.unwrap().0);
        assert_eq!(ran_count, 1);
        assert_eq!(mock.brief_calls.load(Ordering::SeqCst), 1);

        // Merged snapshot terminates polling (`delay == None`).
        let (ran_snap, delay_opt) = forge
            .poll_once("mock", WatchKind::Snapshot, &slice)
            .await
            .unwrap();
        assert!(ran_snap);
        assert_eq!(delay_opt, None);

        // Failure triggers exponential backoff.
        *mock.fail_next.lock() = true;
        assert!(forge.poll_once("mock", WatchKind::Brief, &slice).await.is_err());
        let b1 = forge.next_backoff_ms("mock", WatchKind::Brief);
        assert!(forge.poll_once("mock", WatchKind::Brief, &slice).await.is_err());
        let b2 = forge.next_backoff_ms("mock", WatchKind::Brief);
        assert!(b2 > b1);

        // Session binding appends standard event.
        let store = ctx.get::<SessionStore>().unwrap();
        let sess = store
            .create(SessionId::new("forge-s1"), SessionHeaderMeta::default())
            .unwrap();
        let fs_svc = ctx.get::<ForgeSessionService>().unwrap();
        fs_svc.bind_change_request(&SessionId::new("forge-s1"), r.clone(), "track");
        fs_svc.record_review_changed(&SessionId::new("forge-s1"), &r, json!({ "threads": 1 }));
        let evs = sess.snapshot_events();
        assert!(evs.iter().any(|e| e.event_type() == "forge-session/binding"));
        assert!(evs.iter().any(|e| e.event_type() == "forge/review-changed"));
    }
}
