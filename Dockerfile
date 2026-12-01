# The minimal build environment is the toolchain pinned in go.mod, referenced
# by tag and multiarch index digest. Update both together when go.mod changes.
# It runs on the builder's own platform and cross-compiles for the target, so a
# multi-arch build (docker buildx build --platform linux/amd64,linux/arm64)
# needs no emulation.
FROM --platform=$BUILDPLATFORM golang:1.26.11@sha256:6e59e17a20f13c102e49d82dffab66d41cffe6c266b225d82794328aea859ab5 AS build
ARG TARGETOS
ARG TARGETARCH
# Release identity stamped into the binary (ingestor version, /debug/vars).
# The release workflow and `make docker` pass them; .git is not in the context.
ARG VERSION=devel
ARG REVISION=
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath \
      -ldflags="-s -w -X github.com/okzgn/wal-ingestion-engine-go/v3/internal/buildinfo.version=${VERSION} -X github.com/okzgn/wal-ingestion-engine-go/v3/internal/buildinfo.revision=${REVISION}" \
      -o /out/ingestor ./cmd/ingestor \
 && mkdir -m 0700 /data \
 && chown 65532:65532 /data

# distroless: no shell, no package manager, runs as non-root (uid 65532).
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
ARG VERSION=devel
ARG REVISION=
LABEL org.opencontainers.image.title="WAL Ingestion Engine" \
      org.opencontainers.image.description="Webhook ingestion that answers 200 only after fsync, then delivers at-least-once." \
      org.opencontainers.image.source="https://github.com/okzgn/wal-ingestion-engine-go" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"
COPY --from=build /out/ingestor /usr/local/bin/ingestor
COPY --from=build --chmod=0700 --chown=65532:65532 /data /data

# The admin listener stays on loopback by default: it has no authentication.
# Publish only 8080, and opt in to a remote admin bind explicitly.
ENV LISTEN_ADDR=:8080 \
    ADMIN_ADDR=127.0.0.1:9090 \
    DATA_DIR=/data

# The spool must survive restarts: mount a volume here.
VOLUME /data
EXPOSE 8080

# SIGTERM starts the graceful shutdown, which takes up to SHUTDOWN_TIMEOUT
# (15s by default): give the container a longer stop grace period than that
# (docker stop -t 30, stop_grace_period: 30s, terminationGracePeriodSeconds: 30).
# A SIGKILL is still safe, only less tidy.
STOPSIGNAL SIGTERM

# distroless has no curl: the binary can probe itself. The executor runs inside
# the container, so the default loopback admin address works without exposing it.
HEALTHCHECK --interval=15s --timeout=4s --start-period=5s --retries=3 \
  CMD ["/usr/local/bin/ingestor", "healthcheck"]

ENTRYPOINT ["/usr/local/bin/ingestor"]
