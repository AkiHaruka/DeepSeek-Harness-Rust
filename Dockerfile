# syntax=docker/dockerfile:1

FROM rust:1.88-bookworm AS builder
WORKDIR /src

# Build dsh binary in release mode
COPY . .
RUN cargo build --release -p dsh-cli

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    bubblewrap \
    tini \
 && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin dsh \
 && mkdir -p /data \
 && chown -R dsh:dsh /data

COPY --from=builder /src/target/release/dsh /usr/local/bin/dsh

USER dsh
WORKDIR /data
VOLUME ["/data"]

ENV DSH_HOME=/data \
    DSH_ALLOW_WILDCARD_BIND=1 \
    DSH_SESSION_IDLE_TTL_SECS=900 \
    DSH_SESSION_REAPER_INTERVAL_SECS=60 \
    DSH_SQLITE_MAINTAIN_INTERVAL_SECS=1800 \
    DSH_DRAIN_TIMEOUT_SECS=25

EXPOSE 3080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD curl -fsS http://127.0.0.1:3080/healthz || exit 1

ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/dsh"]
CMD ["--profile", "web", "--host", "0.0.0.0", "--port", "3080", "--allow-wildcard-bind", "--trusted-host", "localhost:3080"]
