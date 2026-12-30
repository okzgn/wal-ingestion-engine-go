# WAL Ingestion Engine

**English** · [Español](README.es.md)

A webhook ingestion engine in Go built around a write-ahead log (WAL). It answers
`200 OK` **only after the message has been fsynced to disk**, then hands it to your
backend at the backend's own pace, with retries, checkpoints and crash recovery.

---

## The problem

When you receive large volumes of third-party webhooks:

1. **Your backend can't keep up.** Proxying requests straight into an API or a database exhausts pools and takes you down.
2. **In-memory queues lose data.** A restart, crash or OOM kill drops every webhook you already acknowledged.
3. **Slow acknowledgements cause retry storms.** Providers time out after 2-5 seconds and send everything again.

## The solution

- **Acknowledge fast, durably.** `200` means the JSON is valid *and* on disk (`fsync`). Anything else is an explicit `4xx` or `503`.
- **Decouple ingestion from delivery.** A fast sequential disk write on one side; a worker pool with retries on the other.
- **Survive crashes.** Interrupted files resume from a checkpoint. `kill -9` in the middle of a load loses nothing that was acknowledged.
- **Shed load honestly.** When the disk fails or is almost full, or the backlog is full, it answers `503` + `Retry-After` instead of accepting what it cannot keep.

---

## Guarantees (and what is *not* guaranteed)

| | |
|---|---|
| **Durability** | A `200` is sent only after `write` + `fsync` of the batch succeeded. A disk error is reported to *every* message of the batch as `503`; it is never acknowledged. |
| **Delivery** | **At-least-once.** After a crash up to `CHECKPOINT_INTERVAL - 1 + SINK_CONCURRENCY` lines per in-flight file can be delivered again (more if a full disk was preventing checkpoints). A graceful stop repeats only what a postponed file had delivered behind its stalled message, and any delivery still unanswered at 90% of `SHUTDOWN_TIMEOUT`. While the process lives, a failed delivery repeats nothing but itself. |
| **Deduplication** | Every delivery carries `X-Delivery-Id: <file>:<line>`, which names one stored message and is identical on every attempt; by default it is also the `Idempotency-Key`. It covers the engine's own redeliveries, **not** a sender that delivers the same event twice (after a timeout or a `503` it retries, and the retry is a new message). For that, point `SINK_KEY_JSON_POINTER` at the sender's event id: see [Deduplicating](#deduplicating). |
| **Ordering** | **None by default.** Files are processed in parallel (`WORKERS`) and so are the messages of a file (`SINK_CONCURRENCY`). With `WORKERS=1` and `SINK_CONCURRENCY=1` messages are delivered in arrival order while the backend and the disk are healthy; a postponed file, or one whose move to `processing/` had to be retried, goes out later, behind newer ones. |
| **No silent loss** | Invalid, oversized or torn lines are never dropped silently: they go **whole** to `failed/<file>.bad`, and a file is deleted only after it was read to its end, its dead letters are fsynced and every line it holds is accounted for; if `failed/` cannot be written the file is kept and retried. After a crash, or a restart while a file was postponed, the dead letters since its last checkpoint can appear twice: deduplicate on the line number. |
| **Giving up** | Only on fresh evidence. A message the backend rejects with a permanent status is dead-lettered at once. One it keeps failing on with a transient error is dead-lettered after it has stalled its file `MAX_LINE_ATTEMPTS` times in a row, **then** a later message of that file is delivered (or `SINK_PROBE_URL` says that the backend takes traffic), **and** the message fails once more after that. Earlier successes and other files are not evidence, so a backend that is down never dead-letters anything, however long it lasts. See [A message the backend cannot take](#a-message-the-backend-cannot-take). |
| **Not provided** | Replication (the disk is the single point of failure), TLS (put a reverse proxy in front), exactly-once delivery. Durability is as good as your disk's `fsync`; check that the write cache is not lying. On Windows there is no directory fsync: renames are written through instead (`MOVEFILE_WRITE_THROUGH`). |

---

## Architecture

```text
              HTTP webhook requests
                       │
                       ▼
      ┌────────────────────────────────────┐
      │  Fiber server                      │   400 empty/invalid JSON   401 bad signature
      │  validate · HMAC · compact to      │   413 too large            415 Content-Encoding
      │  one line · admission control      │   429 rate limit           503 not durable / full
      └────────────────┬───────────────────┘
                       │ Submit() + Receipt.Wait(): durable ACK
                       ▼
      ┌────────────────────────────────────┐
      │  WAL writer (1 goroutine)          │   group commit: gather whatever is queued,
      │  one write + one fsync per batch   │   one write(2), one fsync(2), ack everyone
      │  degraded mode on disk errors      │   rotate at MAX_FILE_SIZE / ROTATION_INTERVAL
      └────────────────┬───────────────────┘
                       │ rotated file: rename + dir fsync
                       ▼
       ingestions/ ──────────► processing/ ──► dispatcher (FIFO, no duplicates, backlog)
                                                   │
                                                   ▼
      ┌────────────────────────────────────┐
      │  Worker pool (WORKERS files)       │   per line: validate → Sink.Deliver with
      │  SINK_CONCURRENCY lines at a time  │   retries; the checkpoint is the contiguous
      │  line reader · retries · checkpoint│   prefix of the file that is dealt with
      └───────┬───────────────┬────────────┘
              │ ok            │ rejected line (invalid / oversize / permanent 4xx / given up on)
              ▼               ▼
        file + ckpt       failed/<file>.bad
        deleted           sink down → file kept, retried later with backoff
```

### Directory lifecycle

| Path (under `DATA_DIR`) | Contents |
| :--- | :--- |
| `ingestions/` | The active WAL file being written and synced. |
| `processing/*.list` | Rotated files waiting for or being processed by a worker. |
| `processing/*.list.ckpt` | Checkpoint: how many lines of that file are fully handled. Two checksummed slots, overwritten in place; a torn write can never lose the previous value. |
| `failed/<file>.bad` | Dead letters, one per line: `<line number>⇥<reason>⇥<payload>`. |
| `failed/<file>.bad.txn` | Journal of the dead letters being appended. It goes away when they are confirmed; a stop or a restart undoes a group that was not, whose lines are still in the data file. |
| `failed/<file>.list` | Files given up on after `MAX_FILE_ATTEMPTS` consecutive delivery stalls (off by default). |
| `processing/<file>.list.gc` | Reserved cleanup name: every line was dealt with and the data is being removed. |
| `processing/<file>.list.quarantine` | Durable marker of a move to `failed/` in progress (`MAX_FILE_ATTEMPTS`); a restart completes it. |
| `spool.lock` | Instance lock (`0600`): a second process on the same `DATA_DIR` refuses to start. |

Directories are created `0700` and files `0600`: they hold whatever the webhooks carried. Windows has no such
modes; there they inherit the permissions of the parent, so create `DATA_DIR` under a private directory.

The engine never empties `failed/`. Archive or delete a `.bad` file only when its `.list` is no longer in
`processing/` (or with the engine stopped): until then the engine may still be appending to it.

On start the engine recovers sequentially, before accepting traffic: sweeps orphan checkpoints, moves any
leftover `ingestions/*.list` into `processing/`, and queues everything in chronological order.

---

## HTTP contract

`POST /webhook` (path configurable) with a JSON body.

| Status | Meaning | Sender should |
| :---: | :--- | :--- |
| `200` | Valid JSON, **durably stored**. | Consider it delivered. |
| `400` | Empty body, invalid UTF-8, not valid JSON, or a malformed request. | Fix the request; do not retry as is. |
| `401` | Missing/invalid signature or stale timestamp. | Check the secret and the scheme. |
| `404` / `405` | Wrong path / method. | Fix the request. |
| `408` | The headers or the body took longer than `READ_TIMEOUT` to arrive. | Retry. |
| `413` | Body larger than `MAX_MESSAGE_SIZE`, declared or chunked. | Send less. |
| `415` | `Content-Encoding` present (compression is refused: it would bypass the size limit and break signatures). | Send it uncompressed. |
| `429` | Per-client rate limit exceeded: see [Behind a reverse proxy](#behind-a-reverse-proxy). | Back off. |
| `431` | More than 8 KiB of headers. | Send fewer. |
| `500` | A bug, logged with its stack trace; the message may or may not be stored. | Retry. |
| `503` + `Retry-After` | See the table below; the `reason` field says which case. | Retry conservatively. |

Every answer but the `200` carries a JSON body, `{"error": "...", "reason": "..."}`, and `rejected` in
`/debug/vars` counts them by reason: `empty_body`, `invalid_json`, `bad_body` (cut off, or badly framed), `error`
(malformed in any other way), `bad_signature`, `not_found`, `method_not_allowed`, `read_timeout`, `too_large`,
`unsupported_encoding`, `rate_limited`, `panic`, and those of a `503`:

| `reason` | Stored? | Cause |
| :--- | :---: | :--- |
| `backlog_full` | No | More than `MAX_BACKLOG_BYTES` waiting for the backend. |
| `failed_full` | No | `failed/` holds more than `MAX_FAILED_BYTES`. |
| `disk_low` | No | The filesystem of `DATA_DIR` has less than `MIN_FREE_BYTES` free. |
| `failed_size_unknown` | No | `MAX_FAILED_BYTES` is set and `failed/` could not be measured recently. |
| `body_memory_full` | No | Request bodies in memory reached `MAX_BODY_MEMORY`. |
| `overloaded` | No | The disk is behind: `QUEUE_SIZE` or `MAX_INFLIGHT_BYTES` reached. |
| `ack_not_queued` | No | `ACK_TIMEOUT` expired before the message was queued. |
| `shutting_down` | No | The engine is stopping. |
| `ack_timeout` | **Maybe** | `ACK_TIMEOUT` expired while the disk was working; the message may still become durable. |
| `unavailable` | **Maybe** | The disk is failing. If the write had already started, the result is indeterminate. |

Retrying is safe in every case, because delivery is at-least-once. Above `MAX_CONNECTIONS` the connection gets
a plain-text `503` with no `reason` or `Retry-After`, counted in `connections_refused`.

Pretty-printed JSON is accepted: each message is compacted to a single line before it is stored.

A refused request is answered as soon as its fate is known, before its body has been read (or even sent, with
`Expect: 100-continue`), and its connection is closed. For a few seconds the engine still takes in, and throws
away, what the sender was writing: most senders read the answer only when they have written everything, and
would find a broken connection instead of a `413`.

### Behind a reverse proxy

TLS, limits per client and the buffering of slow uploads are the job of a reverse proxy in front of the engine
(nginx buffers request bodies by default). `RATE_LIMIT_PER_MINUTE` then has to be told where the real client is:

* Name the proxy in `TRUSTED_PROXIES`. Without it, every request counts as coming from the proxy.
* `PROXY_HEADER` must carry plain addresses. If the proxy adds the port (`203.0.113.7:51000`, as some load
  balancers do), all its clients share one limit, and a warning in the log says so.
* An IPv6 client is counted by its `/64` network, because one customer owns every address in it.
* `0.0.0.0/0` and `::/0` trust whoever reaches the port, who can then choose the address it is counted by.
  They are right only if nothing but the proxy can get there.

### Verifying signatures

`WEBHOOK_SECRET` turns verification on; `WEBHOOK_SIGNATURE_SCHEME` says how the sender signs. Every
scheme is HMAC-SHA256 over the **raw** body.

| Scheme | Header (default) | Signed payload | Replay protection |
| :--- | :--- | :--- | :--- |
| `generic` (default) | `X-Signature-256: sha256=<hex>` | body, or `<ts>.<body>` with `WEBHOOK_TIMESTAMP_HEADER` | only with the timestamp header |
| `github` | `X-Hub-Signature-256: sha256=<hex>` | body | none (GitHub sends no timestamp) |
| `stripe` | `Stripe-Signature: t=<ts>,v1=<hex>` | `<t>.<body>`; any of several `v1` | `WEBHOOK_TOLERANCE` |
| `slack` | `X-Slack-Signature: v0=<hex>` + `X-Slack-Request-Timestamp` | `v0:<ts>:<body>` | `WEBHOOK_TOLERANCE` |

`WEBHOOK_SIGNATURE_HEADER` overrides the header name. What to expect from each sender:

* **Only JSON is accepted.** Choose `application/json` as the content type of a GitHub webhook (the default is a
  form), and use Slack's Events API: slash commands and interactions are forms, and get a `400`.
* **Slack** registers a URL with a signed `url_verification` request. The `slack` scheme answers it with its
  challenge and does not store it.
* **The headers stop here.** Only the compacted body is stored and delivered, so your backend cannot check the
  signature again, nor see what travels in a header alone, such as GitHub's `X-GitHub-Event`.
* **There is one secret at a time.** Once it changes, what is signed with the old one gets a `401`. Stripe signs
  with both while a secret is being rolled; the others depend on their retries, and GitHub does not retry.

---

## Getting started

### Install

Each [release](https://github.com/okzgn/wal-ingestion-engine-go/releases) publishes archives for
Linux (amd64, arm64) and Windows (amd64) with a `SHA256SUMS` file, and a multi-arch image:

```bash
sha256sum --check --ignore-missing SHA256SUMS            # verify the archive you downloaded
docker pull ghcr.io/okzgn/wal-ingestion-engine-go:3      # or :3.1, :3.1.0
go install github.com/okzgn/wal-ingestion-engine-go/v3/cmd/ingestor@latest
ingestor version                                         # ingestor v3.1.0 (commit ...) go1.26.12 linux/amd64
```

A binary from `go install` knows its version but not its commit. macOS works for development, but CI neither
builds nor tests it, and there are no releases for it.

### From source

Requires **Go 1.26.12+** (`go.mod` pins the minimum: earlier 1.26 patch releases carry known
standard-library vulnerabilities; `GOTOOLCHAIN=auto` fetches it).

```bash
git clone https://github.com/okzgn/wal-ingestion-engine-go.git
cd wal-ingestion-engine-go
go run ./cmd/ingestor            # listens on :8080, data in ./data
make build                       # bin/ingestor, with the version stamped in
```

```bash
curl -i -X POST http://localhost:8080/webhook \
     -H "Content-Type: application/json" \
     -d '{"event": "payment_received", "amount": 100, "customer_id": "cust_12345"}'
```

Forward messages to your backend and require signatures:

```bash
SINK_URL=http://localhost:9000/events WEBHOOK_SECRET=change-me go run ./cmd/ingestor
```

```bash
BODY='{"event":"ping"}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac change-me | sed 's/^.* //')
curl -i -X POST http://localhost:8080/webhook -H "X-Signature-256: sha256=$SIG" -d "$BODY"
```

Health and metrics (admin listener, localhost only by default):

```bash
curl localhost:9090/healthz      # process is alive
curl localhost:9090/readyz       # 503 if it cannot take messages: WAL degraded, disk almost full, backlog or failed/ over its limit, stopping
curl localhost:9090/debug/vars   # accepted, rejected{reason}, fsync_*, batch_*, backlog_*, delivered, retried, dead_lettered, degraded, build, ...
```

`build` in `/debug/vars` (and the `starting` log line) names the running version, commit, Go
version and platform, the same as `ingestor version`.

The binary can probe itself without curl or a shell (useful in distroless):

```bash
ingestor healthcheck                       # ADMIN_ADDR or 127.0.0.1:9090
ingestor healthcheck -admin-addr 127.0.0.1:9090
ingestor healthcheck -ready                # /readyz instead of /healthz
```

The flag wins over the environment. An omitted host tries IPv4 and then IPv6 within the same
3-second budget, `0.0.0.0` and `::` stand for the loopback address, and any other host is used as it is.
Redirects and environment proxies are never followed. Exit codes: `0` healthy, `1`
unreachable/non-200/disabled, `2` bad usage or address.

The series of `/debug/vars`, starting with the ones to alert on:

| Metric | Meaning |
| :--- | :--- |
| `backlog_oldest_seconds` | Age of the oldest indexed message still waiting. **The one number to watch**: it grows whatever the reason (slow or failing backend, a file stuck on one message, a handoff that cannot complete). |
| `degraded` | `1` while the WAL cannot write: every request is getting `503`. |
| `disk_low` / `disk_free_bytes` | `1` while messages are refused for lack of disk space, and the space left (`-1` = it cannot be measured, and `MIN_FREE_BYTES` has no effect). |
| `backlog_files` / `backlog_bytes` | Rotated files not dealt with yet, and their size: above `MAX_BACKLOG_BYTES` every request gets a `503`. |
| `files_postponed` / `retried` | Climb while the backend keeps failing: files put aside to be tried later, and deliveries tried again before that. |
| `stalled_lines` | Files currently stuck on one message. |
| `dead_lettered` | Messages written to `failed/`. They wait there until you [replay](#replaying-dead-letters) or discard them. |
| `delivered` | Messages the backend accepted. Without `SINK_URL`, messages discarded. |
| `rejected` | Refused requests, by [reason](#http-contract). |
| `connections_open` / `connections_refused` | Connections being served, and those refused above `MAX_CONNECTIONS`. A refused one never becomes a request, so `rejected` does not count it. |
| `given_up` / `given_up_evidence` | Messages dead-lettered by `MAX_LINE_ATTEMPTS`, split by the evidence (`delivery` or `probe`). |
| `give_up_without_evidence` | Eligible rounds that ended without a safe decision. |
| `failed_bytes` / `failed_size_known` / `failed_scan_age_seconds` | Size of `failed/`, whether the last measurement is fresh, and how old the last complete scan is (`-1` before the first one). |
| `files_rotated` | Files the WAL has closed and handed over. |
| `handoff_pending` / `handoff_pending_bytes` | Rotated files whose move to `processing/` is not confirmed yet. They are part of the backlog. |
| `backlog_unknown_time_files` | Files of the backlog whose age is not known, which `backlog_oldest_seconds` leaves out. |
| `body_reserved_bytes` | Request-body and compaction memory currently reserved. |
| `ack_latency_us_sum` / `ack_count` | Mean time to acknowledge, in microseconds. The pairs `fsync_us_sum` / `fsync_count` and `batch_messages_sum` / `batch_count` give the mean `fsync` time and batch size. |
| `http_ack_ok` | `200` responses selected. `accepted` counts messages confirmed in the WAL, which can include one whose client already timed out. |

---

## Configuration

Every setting is an environment variable and, except the secrets, a flag (`-workers 2`).
**Precedence: flag > environment > default.** An environment variable set to the empty string counts
as set (`ADMIN_ADDR=` disables the admin listener). Sizes take binary (`KiB`, `MiB`, `GiB`) or decimal units
(`KB`, `MB`, `GB`). `ingestor -h` lists every setting. An invalid value or combination stops the start with exit
code `2` and a message naming the setting.

| Variable | Default | Description |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8080` | Webhook listener. |
| `DATA_DIR` | `./data` | Root of `ingestions/`, `processing/`, `failed/`. |
| `ENDPOINT` | `/webhook` | Webhook path, written as it travels (percent-encoded if needed). `*` and `:name` are wildcards: `/hooks/*`. |
| `MAX_MESSAGE_SIZE` | `1MiB` | Largest body; also the HTTP body limit (`413`). At most `16MiB`: the largest line the delivery side reads. |
| `MAX_FILE_SIZE` / `ROTATION_INTERVAL` | `1MiB` / `10s` | Rotate the WAL file at this size (checked after a commit, so a file can exceed it by one batch), or after this long if non-empty. |
| `MAX_BATCH_SIZE` / `MAX_BATCH_BYTES` | `256` / `1048577` | Upper bounds of one group commit. `MAX_BATCH_BYTES` counts bytes on disk including each record's LF, must be at least `MAX_MESSAGE_SIZE + 1`, and is capped at 64 MiB. |
| `COMMIT_LINGER` | `0s` | Optional extra wait to gather a bigger batch (`0` = commit immediately). Must be below `ACK_TIMEOUT`. |
| `QUEUE_SIZE` | `4096` | Capacity of the writer queue, in messages (at most `1048576`). |
| `MAX_INFLIGHT_BYTES` | `64MiB` | `503` above this much data waiting for the disk. |
| `MAX_BODY_MEMORY` | `256MiB` | `503` above this many bytes of raw request bodies plus their compaction scratch (`0` = no limit). Must cover `2*MAX_MESSAGE_SIZE+1`. |
| `MAX_BACKLOG_BYTES` | `1GiB` | `503` above this much unprocessed data on disk (`0` = no limit). |
| `MAX_FAILED_BYTES` | `0` | `503` while `failed/` holds more than this (`0` = no limit). |
| `MIN_FREE_BYTES` | `64MiB` | `503` while the filesystem of `DATA_DIR` has less than this free, so there is always room for checkpoints and dead letters (`0` = no limit). Lower it on a volume of about this size or smaller. |
| `WORKERS` | `4` | Files processed at the same time. |
| `SINK_CONCURRENCY` | `8` | Messages of one file in delivery at the same time (1-64). `WORKERS × SINK_CONCURRENCY` requests can hit the backend at once. `WORKERS=1` with `SINK_CONCURRENCY=1` = in-order delivery. |
| `CHECKPOINT_INTERVAL` | `50` | Lines between checkpoint saves. |
| `SINK_URL` | *(empty)* | Forward each message here with `POST`. Empty = store and discard. `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` are honoured. |
| `SINK_TIMEOUT` | `10s` | Timeout of one delivery request. |
| `SINK_MAX_ATTEMPTS` | `5` | Attempts per message before the file is postponed. |
| `SINK_BACKOFF_BASE` / `SINK_BACKOFF_MAX` | `200ms` / `30s` | Per-message retry backoff (exponential, jittered). |
| `SINK_AUTHORIZATION` | *(empty)* | `Authorization` header sent with every delivery, e.g. `Bearer <token>`. Environment only; values with HTTP control characters are rejected at startup. |
| `SINK_HEADERS` | *(empty)* | Extra delivery headers, `Name: value, Name2: value2`; a value cannot contain a comma. Environment only. `Host`, `Idempotency-Key` and `X-Delivery-Id` are reserved; `Content-Type` can be replaced. |
| `SINK_PERMANENT_STATUSES` | `400,413,415,422` | Destination statuses that dead-letter a message; every other failure is retried. Empty = none. |
| `SINK_KEY_JSON_POINTER` | *(empty)* | JSON Pointer (e.g. `/id`) to the sender's own message id: a number, or a string of 1-200 visible ASCII characters. It becomes the `Idempotency-Key`; without one the key is `<file>:<line>`. |
| `SINK_PROBE_URL` | *(empty)* | A `GET` that answers `2xx` only while the backend can take messages: the evidence for giving up when no later message can be. **Set it if you have little traffic**, and read [the details](#a-message-the-backend-cannot-take) first. Same scheme, host and port as `SINK_URL`, no userinfo or fragment. |
| `FILE_RETRY_BASE` / `FILE_RETRY_MAX` | `1s` / `1m` | Backoff before a postponed file is retried. |
| `MAX_LINE_ATTEMPTS` | `10` | Consider giving up on a message after it has stalled its file this many times in a row; that also takes [evidence](#a-message-the-backend-cannot-take) that the backend is up (`0` = never give up). |
| `MAX_FILE_ATTEMPTS` | `0` | Move a whole file to `failed/` after this many consecutive delivery stalls on the same line (`0` = never). Operational failures use a separate backoff and never consume this counter. |
| `WEBHOOK_SECRET` | *(empty)* | Enables signature verification. Environment only, so it never shows up in a process list. |
| `WEBHOOK_SIGNATURE_SCHEME` | `generic` | `generic`, `github`, `stripe` or `slack`: see [Verifying signatures](#verifying-signatures). |
| `WEBHOOK_SIGNATURE_HEADER` | *(the scheme's)* | Overrides the signature header (`X-Signature-256` for `generic`). |
| `WEBHOOK_TIMESTAMP_HEADER` | *(empty)* | `generic`: if set, the MAC covers `<ts>.<body>` and the timestamp must be fresh (anti-replay). `slack`: overrides `X-Slack-Request-Timestamp`. |
| `WEBHOOK_TOLERANCE` | `5m` | Accepted clock skew for the timestamp. |
| `RATE_LIMIT_PER_MINUTE` | `0` | Per-client limit (`0` = off). |
| `TRUSTED_PROXIES` | *(empty)* | IPs or CIDRs of the reverse proxies whose `PROXY_HEADER` carries the client IP: see [Behind a reverse proxy](#behind-a-reverse-proxy). |
| `PROXY_HEADER` | `X-Forwarded-For` | Header believed from `TRUSTED_PROXIES`; a chain is walked from the right past the trusted hops. |
| `READ_TIMEOUT` / `WRITE_TIMEOUT` / `IDLE_TIMEOUT` | `10s` / `15s` / `60s` | HTTP timeouts. Idle keep-alive connections are closed, so they cannot hold slots or block shutdown. |
| `ACK_TIMEOUT` | `5s` | Max wait for the disk before answering `503`. Must be below `WRITE_TIMEOUT`. |
| `MAX_CONNECTIONS` | `10000` | Max concurrent HTTP connections. Each costs a few KiB until its body is admitted against `MAX_BODY_MEMORY`. |
| `SHUTDOWN_TIMEOUT` | `15s` | Grace period at shutdown; the whole sequence fits in it. Give the supervisor a longer stop timeout. |
| `ADMIN_ADDR` | `127.0.0.1:9090` | Health/metrics listener (`ADMIN_ADDR=` disables it). It has no authentication: keep it on localhost or a trusted network. |
| `ADMIN_PPROF` | `false` | Expose `/debug/pprof` on the admin listener, whose address must then be a loopback one. `cmdline` stays `404` and `seconds` is bounded. |
| `LOG_LEVEL` / `LOG_FORMAT` | `info` / `text` | `debug`/`info`/`warn`/`error`; `text` or `json` (structured, via `log/slog`). |

---

## Integrating your backend

Messages are delivered through the `Sink` interface (`internal/sink`):

```go
type Sink interface {
    Deliver(ctx context.Context, key string, line []byte) error
}
```

* Return `nil` on success.
* Return an error wrapped in `*sink.PermanentError` when retrying cannot help: the line goes to `failed/<file>.bad` and processing continues.
* Return any other error for a transient failure: it is retried with backoff; if it persists the file is kept and retried later. **Nothing after the failed message is skipped or deleted.**
* `key` is `<file>:<line>`, deterministic: use it to deduplicate.
* `line` is borrowed read-only until `Deliver` returns. Do not retain or modify it; copy it if you must keep it. Respect `ctx` and leave no asynchronous work using the buffer.
* `Deliver` is called from several goroutines at once (`WORKERS × SINK_CONCURRENCY`): it must be safe for concurrent use.
* Optional `sink.Preparer` resolves per-line metadata once before the retry loop; optional `sink.Prober` provides same-origin availability evidence. A panic in these methods is an operational error, never a permanent verdict or delivery evidence.

The package is internal, so a sink of your own means a fork, with the new type returned by `newSink` in
`cmd/ingestor/main.go`. A backend that speaks HTTP needs none of this.

The built-in HTTP sink (`SINK_URL`) does a `POST` with `Content-Type: application/json`, `Idempotency-Key`,
`X-Delivery-Id`, `SINK_AUTHORIZATION` and `SINK_HEADERS`. `2xx` is success; `400`, `413`, `415` and `422` are permanent
(`SINK_PERMANENT_STATUSES`); everything else is transient and retried, on purpose: a `401`/`403` after a
credential rotation or a `404` during a deploy is a misconfiguration to fix, not a reason to dead-letter a
backlog. Redirects are never followed (a `301`/`302` would turn the `POST` into a body-less `GET`), so a `3xx`
is a transient error until `SINK_URL` is fixed. A `user:password@` inside `SINK_URL` is rejected: use
`SINK_AUTHORIZATION`. If the destination takes a token in the path or the query, prefer the environment variable to
the flag (a flag shows up in the process list); delivery errors name only the scheme and host, in the log and in `.bad`.

### Deduplicating

Two different things can make your backend see a message twice, and one header cannot cover both:

| Cause | What repeats | Header that stays the same |
| :--- | :--- | :--- |
| The engine redelivers (after a crash, a stop while a file was postponed, or an answer that was lost) | The **same stored message** | `X-Delivery-Id: <file>:<line>` |
| The sender delivers the same event twice (it timed out or got a `503`, and retried) | **Two stored messages** with the same content | Only the sender's own id, inside the body |

By default `Idempotency-Key` equals `X-Delivery-Id`, which covers the first case only. If your senders
put an id in their events, set `SINK_KEY_JSON_POINTER` to it (`/id` for Stripe and most others,
`/event_id` for Slack): its value becomes the `Idempotency-Key` and both cases collapse into one key.
A message where the pointer finds no string or number keeps the engine key.

### A message the backend cannot take

A permanent status (`SINK_PERMANENT_STATUSES`) dead-letters the message at once. A message that makes the
backend answer `500`, or time out, every time looks just like an outage: it is retried, and its file waits
while the others go on. After it has stalled the file `MAX_LINE_ATTEMPTS` times in a row (with the defaults,
some 5 minutes if the backend answers at once and 13 if it times out), the engine looks for evidence that the
backend is up, **produced after yet another failure of that message**:

1. one of the next `SINK_CONCURRENCY` messages of the same file is delivered now; or
2. when none of them can be, because they were all delivered before, are refused, or fail as well,
   `SINK_PROBE_URL` answers `2xx`.

The message is then sent once more, in case an outage had just ended, and only if it fails again does it go to
`failed/`. When several messages of a file fail, they are given up on one at a time. A backend that is down, or
that rejects everything, never loses a message this way.

**With little traffic, set `SINK_PROBE_URL`.** A message among the last `SINK_CONCURRENCY` of its file, and so
any message of a short file, has nothing after it that could be the evidence. Without a probe it is never given
up on: it stays pending, is retried every `FILE_RETRY_MAX`, and shows in `stalled_lines` and
`backlog_oldest_seconds`.

**The probe must fail whenever deliveries would**, so it has to check what they need: the database, the queue. A
liveness page that always answers `200` costs good messages during an outage. As a precaution the engine takes
its word only once after each real delivery, so a bad probe costs one message per outage, not the backlog. The
request carries the same credentials as a delivery.

The count is kept in memory and starts again with the process. `MAX_LINE_ATTEMPTS=0` means "never give up".

### Replaying dead letters

```bash
# payload = third tab-separated field; stop at the first message that is not accepted
cut -f3- data/failed/ingest_....list.bad | while IFS= read -r line; do
  printf '%s' "$line" |
    curl -sS --fail -o /dev/null -X POST --data-binary @- localhost:8080/webhook || { echo "not accepted: $line"; break; }
done
```

A replayed message is a new one, with a new `X-Delivery-Id`. With `WEBHOOK_SECRET` set each request must also be
signed (see [Getting started](#getting-started)). Read the reason in the second field first: what was dead-lettered as
`invalid JSON` or `invalid UTF-8` gets a `400` again, and an oversized line a `413`. An `unterminated line` is what
a crash left of a write that was never acknowledged: its sender got no `200`, and it can be discarded.

A whole file given up on (`failed/<file>.list`, only with `MAX_FILE_ATTEMPTS`) goes back with the engine stopped:
move it and its `.list.ckpt` to `processing/` and start. Delivery goes on from the checkpoint.

---

## Deployment

### Before going to production

* **Authenticate the senders:** `WEBHOOK_SECRET` and the scheme they sign with. TLS comes from the
  [reverse proxy](#behind-a-reverse-proxy).
* **Size the disk** for `MAX_BACKLOG_BYTES` + `MAX_FAILED_BYTES` + `MIN_FREE_BYTES`, on a local file system whose
  `fsync` can be trusted. `failed/` has no limit by default: set `MAX_FAILED_BYTES`, or watch `failed_bytes`.
* **Decide what happens to a message that never gets through:** [`SINK_PROBE_URL`](#a-message-the-backend-cannot-take)
  if there is little traffic, and who looks at `failed/`.
* **Let the backend [deduplicate](#deduplicating).** Delivery is at-least-once.
* **Alert** on `backlog_oldest_seconds`, `degraded`, `disk_low` and `dead_lettered`.
* **Give it time to stop:** the supervisor's stop timeout must be longer than `SHUTDOWN_TIMEOUT`.

### systemd

`deploy/wal-ingestor.service` (next to the binary in the release archives) is a hardened unit with
`LimitNOFILE=65535`, `KillSignal=SIGTERM` and `TimeoutStopSec=30` (longer than `SHUTDOWN_TIMEOUT`). It sets
`StateDirectory=wal-ingestor`, `WorkingDirectory=/var/lib/wal-ingestor` and defaults `DATA_DIR` to that absolute
path, so the spool is never accidentally created under `/` or the build directory. The settings, secret included, live in
`/etc/wal-ingestor/wal-ingestor.env` (`chmod 600`), and the unit does not start without that file: a service
with no `SINK_URL` would accept messages and throw them away. `.env.example` leaves `DATA_DIR` commented: a
relative value is anchored to the unit's state directory, and any other absolute directory needs an
override that adds it to `ReadWritePaths` and gives the service user ownership.

```bash
sudo useradd --system --home-dir /var/lib/wal-ingestor --shell /usr/sbin/nologin wal-ingestor
make build && sudo install -m 0755 bin/ingestor /usr/local/bin/wal-ingestor   # or the binary of a release
sudo install -d -m 0755 /etc/wal-ingestor
sudo install -m 0600 .env.example /etc/wal-ingestor/wal-ingestor.env
sudo install -m 0644 deploy/wal-ingestor.service /etc/systemd/system/
sudo systemctl daemon-reload
```

Edit `/etc/wal-ingestor/wal-ingestor.env` now: at least `SINK_URL` and `WEBHOOK_SECRET`. Then start the service and
look at it, because systemd keeps restarting one that a wrong setting stops:

```bash
sudo systemctl enable --now wal-ingestor
systemctl status wal-ingestor                                                 # "ready" in the log, no restarts
```

If an older installation still exports `DATA_DIR=./data` from its environment file, remove that line
or set the absolute path before upgrading; when an existing spool lives elsewhere, stop the service
and move it explicitly.

### Docker and Kubernetes

The image is distroless and non-root, and probes itself with the `healthcheck` subcommand. Mount a volume on
`/data`:

```bash
docker run -p 8080:8080 -v wal-data:/data -e SINK_URL=http://host.docker.internal:9000/events \
  ghcr.io/okzgn/wal-ingestion-engine-go:3
# or build it yourself (make docker stamps the version):
docker build --build-arg VERSION=v3.1.0 -t wal-ingestion-engine .
```

`host.docker.internal` is the host in Docker Desktop; on Linux add `--add-host=host.docker.internal:host-gateway`.
`localhost` in `SINK_URL` would be the container itself. The image has no shell, and its health check needs the
admin listener: with `ADMIN_ADDR=` the container is reported as unhealthy.

In Kubernetes `/data` needs a persistent volume: without one, a container restart loses acknowledged messages.
Run one replica per volume (a second process is refused). Exec probes need no published admin port; `-ready`
probes `/readyz`:

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata: { name: ingestor }
spec:
  serviceName: ingestor
  replicas: 1
  selector: { matchLabels: { app: ingestor } }
  template:
    metadata: { labels: { app: ingestor } }
    spec:
      terminationGracePeriodSeconds: 30
      securityContext: { runAsNonRoot: true, runAsUser: 65532, runAsGroup: 65532, fsGroup: 65532 }
      containers:
        - name: ingestor
          image: ghcr.io/okzgn/wal-ingestion-engine-go:3
          volumeMounts: [{ name: data, mountPath: /data }]
          livenessProbe:
            exec: { command: ["/usr/local/bin/ingestor", "healthcheck"] }
            timeoutSeconds: 4
          readinessProbe:
            exec: { command: ["/usr/local/bin/ingestor", "healthcheck", "-ready"] }
            timeoutSeconds: 4
  volumeClaimTemplates:
    - metadata: { name: data }
      spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: 5Gi } } }
```

Stop it with `docker stop -t 30` (`stop_grace_period: 30s` in Compose, `terminationGracePeriodSeconds: 30` in
Kubernetes): the 10 s that Docker allows by default are shorter than `SHUTDOWN_TIMEOUT`. The image keeps the admin
listener on `127.0.0.1:9090`, so the built-in `healthcheck` (`exec` inside the container) works without
publishing it. An HTTP probe from outside the container requires an explicit `ADMIN_ADDR` override, a
published port and a trusted network: the listener has no authentication, and pprof is refused on a
non-loopback bind. `/data` is created `0700` and owned by uid `65532`; a bind mount must bring its own
permissions.

### Graceful shutdown

On `SIGINT`/`SIGTERM` the engine stops accepting connections and starts no new delivery. Requests in flight finish
and get their ACK (up to 60% of `SHUTDOWN_TIMEOUT`), the WAL is committed and closed (85%), and the deliveries
already on their way may finish (90%); any left are aborted, and the next start repeats them. Answers given
meanwhile carry `Connection: close`, and connections still busy at the end of the HTTP phase are closed. Files not
finished stay in `processing/` and resume on the next start; the final log line reports how many.

A stop can take as long as your slowest delivery, so the supervisor's stop timeout must be longer than
`SHUTDOWN_TIMEOUT`. The exit code is `0` after a clean stop and `1` if the disk or the workers did not finish in
time (also for a failed start: a busy port, a data directory in use). Neither that nor a `SIGKILL` loses anything,
they are only less tidy: the next start resumes from what is on disk.

---

## Tuning

* **Throughput is bounded by `fsync` latency, not by the HTTP stack.** The group commit amortises one `fsync` across every request that arrived meanwhile, so more concurrency means bigger batches, not slower ones. Rotations hand the file over on their own goroutine, so a rename never delays a commit.
* **Delivery is bounded by your backend, not by the engine.** The ceiling is `WORKERS × SINK_CONCURRENCY ÷ backend latency`: 4 × 8 ÷ 20 ms = 1,600 msg/s with the defaults. Ingestion is far faster than that (over ten thousand per second even with an `fsync` of 1-2 ms), so under sustained load above the ceiling the backlog grows until `MAX_BACKLOG_BYTES` turns it into `503`s. Size it: raise `SINK_CONCURRENCY` first (it also helps when there is a single file), then `WORKERS`, and make sure the backend can take that many requests at once.
* **Delivery latency has a floor.** A message is delivered after its file is rotated: at most `ROTATION_INTERVAL` (10 s) later under light load, sooner once `MAX_FILE_SIZE` fills. Lower `ROTATION_INTERVAL` if seconds matter; the price is more, smaller files.
* **Backend down for long?** `MAX_BACKLOG_BYTES` turns the growing backlog into `503`s instead of filling the disk; the sender retries.
* **Disk full all the same?** Something else can take the space that `MIN_FREE_BYTES` keeps. What was accepted is still delivered, and its files removed, which makes room; only a file with something to write to `failed/` waits until there is some. Nothing is lost.
* **Memory:** request bodies are bounded by `MAX_BODY_MEMORY`, data waiting for the disk by `MAX_INFLIGHT_BYTES`, and each file in delivery holds up to `SINK_CONCURRENCY` messages.
* **Untrusted senders:** a body reserves twice its size from `MAX_BODY_MEMORY` before it arrives, so about 128 slow uploads of 1 MiB can hold the default budget for up to `READ_TIMEOUT` and turn other requests into `503 body_memory_full`. Put a reverse proxy that buffers request bodies in front (nginx does by default), or limit connections per client there.
* **Many connections:** raise the file descriptor limit (`ulimit -n 65535`, or `LimitNOFILE` in systemd).
* **Benchmarks** (see [`docs/benchmarks.md`](docs/benchmarks.md)): on the development machine, ingestion went from 10 to 1,600-2,000 req/s with 1 connection and from 632 to ~35,000 req/s with 64 versus v1, and a third of that on a day when its disk was slower; delivery to a 20 ms backend went from 160 to ~1,000 msg/s with `SINK_CONCURRENCY`.

---

## Upgrading

Between releases of v3, replace the binary or the image: the files on disk do not change. Read *Changed* in the
[changelog](CHANGELOG.md) first, because a release may refuse at startup a setting that an older one ignored.

### Upgrading from v2

v3 picks up a v2.x data directory as it is: the `.list`, `.ckpt` and `.bad` formats did not change,
and nothing is converted. What changed are contracts around it. Check these before upgrading:

1. **Settings that no longer start.** v3 exits with code `2`, naming the setting, when one is wrong or would be
   ignored. These are the ones that v2 let through:
   * `MAX_BATCH_BYTES` below `MAX_MESSAGE_SIZE + 1` or above 64 MiB. The usual case is an explicit
     `MAX_BATCH_BYTES=1MiB` with the default 1 MiB body: remove it (the default is `1048577`) or raise it;
   * `MAX_BODY_MEMORY` below `2*MAX_MESSAGE_SIZE + 1`, `COMMIT_LINGER` not below `ACK_TIMEOUT`, `QUEUE_SIZE` above
     `1048576`;
   * `SINK_URL` with spaces around it or an impossible port; `SINK_AUTHORIZATION`, `SINK_HEADERS` or
     `SINK_KEY_JSON_POINTER` without a `SINK_URL`, with control characters, or setting `Host`;
   * `ENDPOINT` with anything but a path;
   * `WEBHOOK_SIGNATURE_HEADER` without a `WEBHOOK_SECRET`; it, `WEBHOOK_TIMESTAMP_HEADER` or `PROXY_HEADER` with
     something that is not a header name; `TRUSTED_PROXIES` with a zone (`fe80::1%eth0`);
   * `ADMIN_PPROF=true` with an `ADMIN_ADDR` that is not a loopback address.
2. **Container health probes.** The image keeps the admin listener on `127.0.0.1:9090`. An HTTP probe
   from outside the container (Kubernetes `httpGet`, a load balancer) stops working: switch to the
   exec probes `ingestor healthcheck` and `ingestor healthcheck -ready`, or set `ADMIN_ADDR=:9090`
   explicitly on a trusted network.
3. **Senders.** `503 ack_timeout` now means *indeterminate*: the message may still have been stored.
   `503 ack_not_queued` means it never was. Retrying either is safe (delivery is at-least-once and
   keyed). A body that is not valid UTF-8 gets a `400`.
4. **Small disks.** Less than `MIN_FREE_BYTES` (64 MiB) free means `503 disk_low`: lower it on a volume of about
   that size.
5. **Dashboards and alerts.** `accepted` counts messages confirmed in the WAL; use `http_ack_ok` for
   "`200` responses". New series: `handoff_pending_bytes`, `backlog_unknown_time_files`,
   `failed_size_known`, `failed_scan_age_seconds`, `given_up_evidence`, `give_up_without_evidence`,
   `body_reserved_bytes`, `disk_low`, `disk_free_bytes`, `connections_open`, `connections_refused` and `build`.
6. **Giving up.** `MAX_LINE_ATTEMPTS` needs [evidence](#a-message-the-backend-cannot-take) produced after the
   failure: with little traffic, set `SINK_PROBE_URL`. `MAX_FILE_ATTEMPTS` counts only consecutive stalls on the
   same line.
7. **systemd.** The unit does not start without `/etc/wal-ingestor/wal-ingestor.env`.
8. **Go users.** The module path is `github.com/okzgn/wal-ingestion-engine-go/v3`.

**Procedure.** Stop v2 gracefully (`systemctl stop wal-ingestor`, `docker stop -t 30`), replace the
binary or image, start v3, and check the `starting` log line for the deployed version and `/readyz`. v3
recovers what v2 left in `ingestions/` and `processing/`.

**Rolling back to v2.2.** Stop v3 gracefully, then look for names v2.2 does not know:

```bash
find "$DATA_DIR" -name '*.list.gc' -o -name '*.bad.txn' -o -name '*.list.quarantine'
```

A `.list.gc` is a delivered file whose removal did not finish, a `.bad.txn` an interrupted dead-letter
append, a `.quarantine` a file half-moved to `failed/`. If any is listed, start v3 once more: its
recovery completes them at startup, before it accepts traffic. Stop it again when none remain, then
start v2.2. Messages accepted by v3 are ordinary `.list` lines and v2.2 delivers them.

### Migrating from v1

| v1 | v2 and later |
| :--- | :--- |
| `go run .` (root `ingestor.go`) | `go run ./cmd/ingestor` |
| Port `80`, constants in the source | `LISTEN_ADDR=:8080` by default; everything is configurable. Use `LISTEN_ADDR=:80` for the old port. |
| `./ingestions`, `./processing`, `./failed` in the working directory | Under `DATA_DIR` (`./data`). Use `DATA_DIR=.` to keep the old layout. |
| `*.list.done` text checkpoints | `*.list.ckpt` binary checkpoints. A `.done` is imported only when every line it claims is valid, terminated JSON inside the delivery limit; otherwise the file is reprocessed from the start so invalid historical lines reach `.bad`. |
| Backend error → rest of the file deleted | Backend error → file kept, retried with backoff. |
| Any body accepted with `200` | Invalid JSON `400`, oversized `413`. |

---

## Development

```bash
make test          # unit + end-to-end tests
make test-short    # skip the end-to-end tests
make race          # with the race detector (needs a C toolchain)
make bench         # WAL micro-benchmarks
make lint          # golangci-lint
make vuln          # govulncheck
make check         # fmt, vet, lint, vuln and test; CI adds the race detector and the platform builds
```

CI (`.github/workflows/ci.yml`) runs on every push to `main`, on every pull request, and once a week, so a
vulnerability published after the last push is noticed. It runs vet and the race tests on Linux and Windows,
golangci-lint and govulncheck for both systems, and the 386 and arm64 builds; it starts the systemd unit with its
restrictions, builds the image, and sends a message through each.

To release, add a `## vX.Y.Z — YYYY-MM-DD` section to `CHANGELOG.md` and wait for CI to pass on that exact
`main` commit before pushing the tag. `.github/workflows/release.yml` reruns CI on the tagged commit
and publishes the archives, `SHA256SUMS` and the image; `latest` and the `3` and `3.1` tags move last, once the
published image has been seen to run. The tag's major version must match the module path (`/v3`), and its section
of the changelog must have a date. Keep published tags immutable: Go module proxies can cache a tag as soon as it
is pushed, before the release assets are published.

The end-to-end tests (`internal/e2e`) build the real binary, point it at a fake backend and `kill -9` it
mid-load, then check that every acknowledged message reached the backend. A killed process keeps its page
cache, so a second test (`TestPowerLoss_AcknowledgedMessagesSurvive`) rebuilds the disk from what had
actually been fsynced at a chosen instant and checks the same thing. `docs/regressions.md` lists the bugs
found so far and the tests that now cover them. `tools/loadgen` (`make loadgen`) is the load generator used
for the benchmarks; with `-sink-addr` it also runs a backend with a fixed latency and reports the drain rate.

[`README.es.md`](README.es.md) is the Spanish translation of this file: change both together.

Security reports: see [`SECURITY.md`](SECURITY.md).

---

## License

MIT License.

Copyright © 2026 [OKZGN](https://okzgn.com)
