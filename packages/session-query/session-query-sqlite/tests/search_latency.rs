use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dsh_cordis::{Context, Plugin};
use dsh_llm::{ContentBlock, MessageSource, create_user_message};
use dsh_session::{SessionEventData, SessionHeaderMeta, SessionStore, SurfaceOp};
use dsh_session_persistence_jsonl::JsonlPersistencePlugin;
use dsh_session_query::service::{
    SessionQueryEngine, collect_live_preferred_corpus, load_live_preferred_log,
};
use dsh_session_query::types::SessionSearchRequest;
use dsh_session_query_sqlite::{OpenAt, SessionQuerySqliteConfig, SqliteSessionQueryEngine};
use dsh_util::SessionId;

const SESSIONS: usize = 200;
const EVENTS_PER_SESSION: usize = 32;
const REPEATS: usize = 7;

struct CorpusDirectory(PathBuf);

impl Drop for CorpusDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn store_at(ctx: &Context, root: &Path) -> anyhow::Result<Arc<SessionStore>> {
    let store = SessionStore::new(ctx.clone());
    JsonlPersistencePlugin
        .apply(ctx, serde_json::json!({ "root": root }))
        .await?;
    Ok(store)
}

#[tokio::test]
#[ignore = "run explicitly in release mode to measure session search"]
async fn persisted_corpus_latency() -> anyhow::Result<()> {
    let path = std::env::temp_dir().join(format!("dsh-search-{}", dsh_util::random_uuid()));
    std::fs::create_dir(&path)?;
    let corpus_dir = CorpusDirectory(path);
    let writer = store_at(&Context::root(), &corpus_dir.0).await?;
    for index in 0..SESSIONS {
        let id = SessionId::new(format!("benchmark-{index:04}"));
        let session = writer.create(id.clone(), SessionHeaderMeta::default())?;
        for event in 0..EVENTS_PER_SESSION {
            let text = if index % 10 == 0 && event == 0 {
                "calibrationmarker was requested for the local test fixture".to_owned()
            } else {
                format!("text for event {event} in test session {index}")
            };
            session.append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text { text }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )?;
        }
        writer.flush(&id).await?;
    }

    let reader_ctx = Context::root();
    let _reader = store_at(&reader_ctx, &corpus_dir.0).await?;
    let engine = SqliteSessionQueryEngine::new(
        &reader_ctx,
        SessionQuerySqliteConfig {
            path: Some(":memory:".into()),
            open_at: OpenAt::FirstSearch,
            ..Default::default()
        },
    )?;
    let search = || async {
        let start = Instant::now();
        let page = engine
            .search_sessions(SessionSearchRequest {
                query: "calibrationmarker".into(),
                limit: Some(SESSIONS / 10),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page.hits.len(), SESSIONS / 10);
        start.elapsed()
    };
    let first = search().await;
    let mut searches = Vec::new();
    let mut reads = Vec::new();
    for _ in 0..REPEATS {
        searches.push(search().await);
        let start = Instant::now();
        let mut count = 0;
        for record in collect_live_preferred_corpus(&reader_ctx).await? {
            assert!(record.persisted && !record.live);
            let snapshot = load_live_preferred_log(&reader_ctx, &record.header.id).await?;
            count += snapshot.events.len();
        }
        assert_eq!(count, SESSIONS * EVENTS_PER_SESSION);
        reads.push(start.elapsed());
    }
    searches.sort_unstable();
    reads.sort_unstable();

    // Measure incremental search latency after appending one event to a single session.
    let target_id = SessionId::new("benchmark-0000");
    let target_sess = writer.resume(&target_id, None).await?;
    target_sess.append(
        SessionEventData::UserMessage(create_user_message(
            vec![ContentBlock::Text {
                text: "incrementalmarker appended after steady index".to_owned(),
            }],
            MessageSource::User,
        )),
        Some(SurfaceOp::append()),
        None,
    )?;
    writer.flush(&target_id).await?;
    let inc_start = Instant::now();
    let inc_page = engine
        .search_sessions(SessionSearchRequest {
            query: "incrementalmarker".into(),
            limit: Some(10),
            ..Default::default()
        })
        .await
        .unwrap();
    let inc_elapsed = inc_start.elapsed();
    assert_eq!(inc_page.hits.len(), 1);
    assert_eq!(inc_page.hits[0].session.header.id, target_id);

    let ms = |duration: Duration| duration.as_secs_f64() * 1_000.0;
    println!(
        "{SESSIONS} sessions × {EVENTS_PER_SESSION} events, {REPEATS} repeats: first {:.2} ms, repeated median {:.2} ms, single-append incremental {:.2} ms, corpus read median {:.2} ms",
        ms(first),
        ms(searches[REPEATS / 2]),
        ms(inc_elapsed),
        ms(reads[REPEATS / 2])
    );
    Ok(())
}
