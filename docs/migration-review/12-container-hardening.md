# 12 - Linux Container Hardening (7×24 Operations)

Date: 2026-12-01  
Baseline: `dsh-rs/master` (post-`c2d0f27`, `0.2.3-alpha.3` core parity)

## Scope & Invariant

Model-facing prompts, tool schemas, message ordering, and retry semantics remain strictly locked to `../deepseek-harness@841f76d3c5` (`0.2.3-alpha.3`). All hardening changes are runtime/residency/operations-only and transparent to the model.

## Changes Implemented

1. **Idle Session Eviction & Residency Lifecycle (`dsh-session`)**
   - `Session`: tracks `last_touched` (`AtomicU64`) on creation, `get()`, `resume()`, and `append()`, exposing `touch()` and `idle_ms()`.
   - `SessionStore`: adds `register_pin()`, `is_pinned()`, `resident_count()`, `evict()`, `evict_idle()`, and `spawn_reaper(ResidencyConfig::from_env())`.
   - Emits `session/disposed` (`SessionDisposedEvent`) upon eviction.
   - Eviction is active in `web` profile (default `DSH_SESSION_IDLE_TTL_SECS=900`, `DSH_SESSION_REAPER_INTERVAL_SECS=60`, `0` disables) and disabled for CLI/SDK/ACP/headless.

2. **Per-Session Cache Cleanup & Pinning**
   - `SessionPersistence::release()` implemented in `dsh-session-persistence-sqlite` (clears `pending_batches` and `leases`) and `dsh-session-persistence-jsonl` (clears `paths` and queue state).
   - `session/disposed` listeners clean per-session state in `dsh-agent` (also pins active/pending agents), `dsh-sandbox`, `dsh-ptc-runtime` (also pins active calls/resets), `dsh-subagent` (also pins active child agents), `dsh-context`, `dsh-compaction`, and `dsh-api`.

3. **Container Signals, Probes, Wildcard Bind & Fixed Token (`dsh-gateway`, `dsh-cli`)**
   - `GET /healthz` (200 OK liveness) and `GET /readyz` (200 OK when SQLite `check_ready()` succeeds and not draining; 503 during drain or SQLite failure).
   - Unix `SIGTERM` + `SIGINT` handling in `web` profile: marks `/readyz` draining, waits up to `DSH_DRAIN_TIMEOUT_SECS` (default `25s`) for active agents, flushes resident sessions, runs SQLite maintenance, and shuts down the HTTP/WS server with a 5s bound.
   - `--allow-wildcard-bind` / `DSH_ALLOW_WILDCARD_BIND=1`: opt-in support for binding `0.0.0.0`/`::` (requires non-empty `trustedHosts`).
   - `DSH_WEB_TOKEN` / `DSH_WEB_TOKEN_FILE`: optional fixed web launch token (never printed to stdout when configured).

4. **SQLite Maintenance (`dsh-session-persistence-sqlite`, `dsh-cli`)**
   - Non-destructive `maintain()` (`PRAGMA wal_checkpoint(TRUNCATE); PRAGMA optimize;`) scheduled in `web` profile every `DSH_SQLITE_MAINTAIN_INTERVAL_SECS` (default `1800s`) and on graceful shutdown. No historical session data or attachments are auto-deleted.

5. **Container Packaging**
   - Multi-stage `Dockerfile` (`rust:1.88-bookworm` -> `debian:bookworm-slim` with `tini`, `bubblewrap`, `curl`, `ca-certificates`, non-root `dsh` user, `VOLUME /data`, `HEALTHCHECK`).
   - `docker-compose.yml` (`init: true`, `restart: unless-stopped`, `stop_grace_period: 40s`, `/readyz` healthcheck, persistent `dsh_data` volume).
