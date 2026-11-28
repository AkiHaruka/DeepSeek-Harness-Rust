//! `SessionQueryEngine` trait and backend-agnostic read/filter/trace service implementation.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context};
use dsh_session::{derive_messages_from_events, SessionEvent, SessionHeader, SessionStore};
use dsh_session_format::FormatStatus;
use dsh_util::SessionId;

use crate::extract::{build_event_records, build_search_documents, compute_session_list_metadata, trace_event, trace_lineage};
use crate::types::{
    SessionAvailability, SessionEventRecord, SessionEventResultFilter, SessionEventSearchDocument,
    SessionEventSearchPage, SessionEventSearchRequest, SessionEventSurface, SessionEventTrace,
    SessionLineageTrace, SessionListMetadata, SessionQueryError, SessionQueryErrorCode,
    SessionRecord, SessionResultFilter, SessionSearchPage, SessionSearchRequest,
    SESSION_QUERY_READ_WINDOW_MAX,
};

#[derive(Debug, Clone)]
pub struct SessionLogSnapshot {
    pub session: SessionHeader,
    pub inherited_event_count: u64,
    pub events: Vec<SessionEvent>,
    pub metadata: SessionListMetadata,
}

#[derive(Debug, Clone)]
pub struct SessionEventWindow {
    pub session: SessionHeader,
    pub target: SessionEventRecord,
    pub events: Vec<SessionEvent>,
}

/// Live-preferred session query engine (`ctx.sessionQuery`).
pub trait SessionQueryEngine: Send + Sync {
    fn list_sessions(&self) -> BoxFuture<'_, Result<Vec<SessionRecord>, SessionQueryError>>;

    fn read_session_log(
        &self,
        id: &SessionId,
    ) -> BoxFuture<'_, Result<SessionLogSnapshot, SessionQueryError>>;

    fn trace_lineage(
        &self,
        id: &SessionId,
    ) -> BoxFuture<'_, Result<SessionLineageTrace, SessionQueryError>>;

    fn trace_event(
        &self,
        id: &SessionId,
        seq: u64,
    ) -> BoxFuture<'_, Result<SessionEventTrace, SessionQueryError>>;

    fn read_event_window(
        &self,
        id: &SessionId,
        seq: u64,
        before: usize,
        after: usize,
    ) -> BoxFuture<'_, Result<SessionEventWindow, SessionQueryError>>;

    fn search_sessions(
        &self,
        request: SessionSearchRequest,
    ) -> BoxFuture<'_, Result<SessionSearchPage, SessionQueryError>>;

    fn search_events(
        &self,
        request: SessionEventSearchRequest,
    ) -> BoxFuture<'_, Result<SessionEventSearchPage, SessionQueryError>>;
}

#[derive(Debug, Clone)]
pub struct LivePreferredSessionInfo {
    pub record: SessionRecord,
    pub persisted_revision: Option<String>,
    pub live_seq: Option<u64>,
    pub live_last_time: Option<u64>,
    pub live_instance_id: Option<usize>,
}

/// Gather live-preferred `SessionRecord` metadata plus lightweight revision/seq tokens
/// without opening or decompressing full historical session logs.
pub async fn collect_live_preferred_infos(
    ctx: &Context,
) -> Result<Vec<LivePreferredSessionInfo>, SessionQueryError> {
    let Some(store) = ctx.get::<SessionStore>() else {
        return Ok(Vec::new());
    };
    let live_sessions = store.list();
    let persisted_snapshots = store.list_persisted_snapshots().await.map_err(|e| {
        SessionQueryError::new(SessionQueryErrorCode::PersistenceFailed, e.to_string())
    })?;
    let mut persisted_by_id: HashMap<String, (SessionHeader, String)> = persisted_snapshots
        .into_iter()
        .map(|s| (s.header.id.as_str().to_string(), (s.header, s.revision)))
        .collect();

    let mut infos = Vec::new();
    let mut seen = HashSet::new();

    for sess in live_sessions {
        let sid = sess.id();
        let persisted_rev = persisted_by_id
            .remove(sid.as_str())
            .map(|(_, rev)| rev);
        let is_persisted = persisted_rev.is_some();
        let live_seq = sess.seq();
        let live_last_time = sess.last_event_meta().map(|(_, t)| t);
        let live_instance_id = Some(Arc::as_ptr(&sess) as usize);
        infos.push(LivePreferredSessionInfo {
            record: SessionRecord {
                header: sess.header().clone(),
                live: true,
                persisted: is_persisted,
                format_status: Some(FormatStatus::Current),
            },
            persisted_revision: persisted_rev,
            live_seq: Some(live_seq),
            live_last_time,
            live_instance_id,
        });
        seen.insert(sid.as_str().to_string());
    }

    for (id_str, (hdr, rev)) in persisted_by_id {
        if seen.insert(id_str) {
            infos.push(LivePreferredSessionInfo {
                record: SessionRecord {
                    header: hdr,
                    live: false,
                    persisted: true,
                    format_status: Some(FormatStatus::Current),
                },
                persisted_revision: Some(rev),
                live_seq: None,
                live_last_time: None,
                live_instance_id: None,
            });
        }
    }

    Ok(infos)
}

/// Gather live-preferred `SessionRecord` list from `SessionStore` + configured persistence backend.
pub async fn collect_live_preferred_corpus(ctx: &Context) -> Result<Vec<SessionRecord>, SessionQueryError> {
    Ok(collect_live_preferred_infos(ctx)
        .await?
        .into_iter()
        .map(|info| info.record)
        .collect())
}

pub async fn compute_session_list_metadata_from_engine(
    engine: &dyn SessionQueryEngine,
    id: &SessionId,
) -> Option<SessionListMetadata> {
    engine.read_session_log(id).await.ok().map(|s| s.metadata)
}

/// Load a live-preferred complete raw event snapshot from `SessionStore`.
pub async fn load_live_preferred_log(
    ctx: &Context,
    id: &SessionId,
) -> Result<SessionLogSnapshot, SessionQueryError> {
    let store = ctx.get::<SessionStore>().ok_or_else(|| {
        SessionQueryError::new(
            SessionQueryErrorCode::SessionNotFound,
            "sessions store is not mounted",
        )
    })?;
    if let Some(sess) = store.get(id) {
        let events = sess.snapshot_events();
        let header = sess.header().clone();
        let metadata = compute_session_list_metadata(&events);
        let inherited_event_count = events
            .iter()
            .rfind(|ev| ev.event_type() == "session/end-seed")
            .map(|ev| ev.seq.as_u64())
            .unwrap_or(0);
        return Ok(SessionLogSnapshot {
            session: header,
            inherited_event_count,
            events,
            metadata,
        });
    }
    let Some(persistence) = store.persistence() else {
        return Err(SessionQueryError::new(
            SessionQueryErrorCode::SessionNotFound,
            format!("session {:?} not found", id.as_str()),
        ));
    };
    let Some((header, events)) = persistence.open(id, None).await.map_err(|e| {
        SessionQueryError::new(SessionQueryErrorCode::PersistenceFailed, e.to_string())
    })?
    else {
        return Err(SessionQueryError::new(
            SessionQueryErrorCode::SessionNotFound,
            format!("session {:?} not found", id.as_str()),
        ));
    };
    let metadata = compute_session_list_metadata(&events);
    let inherited_event_count = events
        .iter()
        .rfind(|ev| ev.event_type() == "session/end-seed")
        .map(|ev| ev.seq.as_u64())
        .unwrap_or(0);
    // Sanity check surface derivation doesn't panic.
    let _ = derive_messages_from_events(&events);
    Ok(SessionLogSnapshot {
        session: header,
        inherited_event_count,
        events,
        metadata,
    })
}

pub fn matches_session_filters(record: &SessionRecord, filters: &[SessionResultFilter]) -> bool {
    for filter in filters {
        match filter {
            SessionResultFilter::Id { values } => {
                if !values.iter().any(|v| v == record.header.id.as_str()) {
                    return false;
                }
            }
            SessionResultFilter::Cwd { values } => {
                if !values.iter().any(|v| v.as_deref() == record.header.cwd.as_deref()) {
                    return false;
                }
            }
            SessionResultFilter::CreatedAt { min, max } => {
                if let Some(m) = min
                    && record.header.created_at < *m
                {
                    return false;
                }
                if let Some(m) = max
                    && record.header.created_at > *m
                {
                    return false;
                }
            }
            SessionResultFilter::Parent { values } => {
                let p = record.header.parent_session.as_ref().map(|s| s.as_str());
                if !values.iter().any(|v| v.as_deref() == p) {
                    return false;
                }
            }
            SessionResultFilter::Availability { values } => {
                let ok = values.iter().any(|a| match a {
                    SessionAvailability::Live => record.live,
                    SessionAvailability::Persisted => record.persisted,
                });
                if !ok {
                    return false;
                }
            }
        }
    }
    true
}

pub fn matches_event_filters(
    doc: &SessionEventSearchDocument,
    filters: &[SessionEventResultFilter],
) -> bool {
    for filter in filters {
        match filter {
            SessionEventResultFilter::Seq { min, max } => {
                if let Some(m) = min
                    && doc.seq < *m
                {
                    return false;
                }
                if let Some(m) = max
                    && doc.seq > *m
                {
                    return false;
                }
            }
            SessionEventResultFilter::Time { min, max } => {
                if let Some(m) = min
                    && doc.time < *m
                {
                    return false;
                }
                if let Some(m) = max
                    && doc.time > *m
                {
                    return false;
                }
            }
            SessionEventResultFilter::Type { values } => {
                if !values.iter().any(|v| v == &doc.event_type) {
                    return false;
                }
            }
            SessionEventResultFilter::Surface { values } => {
                if !values.contains(&doc.surface) {
                    return false;
                }
            }
            SessionEventResultFilter::Text { text } => {
                if !text.is_empty()
                    && !doc.text.to_lowercase().contains(&text.to_lowercase())
                {
                    return false;
                }
            }
        }
    }
    true
}

/// Read an inclusive window around `seq` with validation matching `readWindowMax`.
pub fn extract_event_window(
    snapshot: &SessionLogSnapshot,
    seq: u64,
    before: usize,
    after: usize,
    max_window: usize,
) -> Result<SessionEventWindow, SessionQueryError> {
    if before > max_window || after > max_window {
        return Err(SessionQueryError::new(
            SessionQueryErrorCode::InvalidWindow,
            format!("event window before/after cannot exceed {max_window}"),
        ));
    }
    let idx = snapshot
        .events
        .iter()
        .position(|ev| ev.seq.as_u64() == seq)
        .ok_or_else(|| {
            SessionQueryError::new(
                SessionQueryErrorCode::EventNotFound,
                format!("session {:?} has no event at seq {seq}", snapshot.session.id.as_str()),
            )
        })?;
    let records = build_event_records(&snapshot.session.id, &snapshot.events)?;
    let target = records[idx].clone();
    let start = idx.saturating_sub(before);
    let end = (idx + after + 1).min(snapshot.events.len());
    Ok(SessionEventWindow {
        session: snapshot.session.clone(),
        target,
        events: snapshot.events[start..end].to_vec(),
    })
}

/// Concrete sized handle holding an `Arc<dyn SessionQueryEngine>` in `Context`.
#[derive(Clone)]
pub struct SessionQueryHandle(pub Arc<dyn SessionQueryEngine>);

/// Register a `SessionQueryEngine` onto `ctx` under `"sessionQuery"`.
pub fn register_query_engine(ctx: &Context, engine: Arc<dyn SessionQueryEngine>) {
    ctx.provide_named("sessionQuery", Arc::new(SessionQueryHandle(engine)));
}

/// Resolve the active `SessionQueryEngine` from `ctx`.
pub fn get_query_engine(ctx: &Context) -> Option<Arc<dyn SessionQueryEngine>> {
    ctx.get_named("sessionQuery")
        .and_then(|any| any.downcast::<SessionQueryHandle>().ok())
        .map(|h| Arc::clone(&h.0))
}

/// Basic non-FTS fallback implementation (`SessionQueryEngine`) usable standalone or as fallback.
pub struct BasicSessionQueryEngine {
    ctx: Context,
}

impl BasicSessionQueryEngine {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let eng = Arc::new(Self { ctx: ctx.clone() });
        register_query_engine(ctx, Arc::clone(&eng) as Arc<dyn SessionQueryEngine>);
        eng
    }
}

impl SessionQueryEngine for BasicSessionQueryEngine {
    fn list_sessions(&self) -> BoxFuture<'_, Result<Vec<SessionRecord>, SessionQueryError>> {
        Box::pin(async move { collect_live_preferred_corpus(&self.ctx).await })
    }

    fn read_session_log(
        &self,
        id: &SessionId,
    ) -> BoxFuture<'_, Result<SessionLogSnapshot, SessionQueryError>> {
        let id = id.clone();
        Box::pin(async move { load_live_preferred_log(&self.ctx, &id).await })
    }

    fn trace_lineage(
        &self,
        id: &SessionId,
    ) -> BoxFuture<'_, Result<SessionLineageTrace, SessionQueryError>> {
        let id = id.clone();
        Box::pin(async move {
            let corpus = collect_live_preferred_corpus(&self.ctx).await?;
            trace_lineage(&corpus, &id)
        })
    }

    fn trace_event(
        &self,
        id: &SessionId,
        seq: u64,
    ) -> BoxFuture<'_, Result<SessionEventTrace, SessionQueryError>> {
        let id = id.clone();
        Box::pin(async move {
            let snap = load_live_preferred_log(&self.ctx, &id).await?;
            trace_event(&id, &snap.events, seq)
        })
    }

    fn read_event_window(
        &self,
        id: &SessionId,
        seq: u64,
        before: usize,
        after: usize,
    ) -> BoxFuture<'_, Result<SessionEventWindow, SessionQueryError>> {
        let id = id.clone();
        Box::pin(async move {
            let snap = load_live_preferred_log(&self.ctx, &id).await?;
            extract_event_window(&snap, seq, before, after, SESSION_QUERY_READ_WINDOW_MAX)
        })
    }

    fn search_sessions(
        &self,
        _request: SessionSearchRequest,
    ) -> BoxFuture<'_, Result<SessionSearchPage, SessionQueryError>> {
        Box::pin(async {
            Err(SessionQueryError::new(
                SessionQueryErrorCode::SearchDisabled,
                "full-text session search requires session-query-sqlite",
            ))
        })
    }

    fn search_events(
        &self,
        request: SessionEventSearchRequest,
    ) -> BoxFuture<'_, Result<SessionEventSearchPage, SessionQueryError>> {
        Box::pin(async move {
            let sid = SessionId::new(request.session_id);
            let snap = load_live_preferred_log(&self.ctx, &sid).await?;
            let docs = build_search_documents(&sid, &snap.events)?;
            let query_lc = request.query.trim().to_lowercase();
            let mut hits = Vec::new();
            let limit = request.limit.unwrap_or(20).clamp(1, 100);
            for doc in docs {
                if !matches_event_filters(&doc, &request.filters) {
                    continue;
                }
                if !query_lc.is_empty() && !doc.text.to_lowercase().contains(&query_lc) {
                    continue;
                }
                let count = if query_lc.is_empty() {
                    1
                } else {
                    doc.text.to_lowercase().matches(&query_lc).count()
                };
                hits.push(crate::types::SessionEventSearchHit {
                    event: SessionEventRecord {
                        session_id: doc.session_id,
                        seq: doc.seq,
                        event_type: doc.event_type,
                        time: doc.time,
                        surface: doc.surface,
                    },
                    snippet: doc.text.chars().take(240).collect(),
                    match_count: count,
                    score: count as i64 * 100,
                });
                if hits.len() >= limit {
                    break;
                }
            }
            Ok(SessionEventSearchPage {
                hits,
                next_cursor: None,
            })
        })
    }
}

pub fn default_surface_label(s: SessionEventSurface) -> &'static str {
    match s {
        SessionEventSurface::Current => "current",
        SessionEventSurface::Shadowed => "shadowed",
        SessionEventSurface::LogOnly => "log-only",
    }
}
