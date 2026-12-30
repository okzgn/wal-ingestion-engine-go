# Changelog

## v3.1.0 — 2026-12-30

**If you set `SINK_PROBE_URL`, upgrade now:** every v3.0 release can delete messages that it never delivered
(see *Fixed*). The on-disk formats do not change. Read *Changed* before upgrading.

### Added

* `MIN_FREE_BYTES` (`64MiB` by default, `0` = no limit): while the filesystem of `DATA_DIR` has less than
  this free the engine answers `503 disk_low`, so checkpoints and dead letters always have room. **A volume
  of about that size or smaller must lower it**, or it accepts nothing. New series: `disk_low` and
  `disk_free_bytes`.
* The `slack` scheme answers the `url_verification` request with its challenge. The scheme was documented, but
  Slack could not register a URL against the engine (`TestHandler_SlackURLVerification`).
* `connections_open` and `connections_refused`, and a warning when connections are refused above
  `MAX_CONNECTIONS` or cannot be accepted. Nothing showed it before (`TestConnections_RefusalsAreVisible`).
* The README in Spanish: `README.es.md`.

### Changed

* Settings that were ignored, or that broke something later, are now refused at startup: an `ENDPOINT` that no
  request can match (a query, a fragment, a space, characters that need encoding); a `SINK_URL` with spaces around
  it or an impossible port; `SINK_AUTHORIZATION`, `SINK_HEADERS` or `SINK_KEY_JSON_POINTER` without `SINK_URL`;
  `WEBHOOK_SIGNATURE_HEADER` without `WEBHOOK_SECRET`; a zone in `TRUSTED_PROXIES`; a `COMMIT_LINGER` not below
  `ACK_TIMEOUT`; a `QUEUE_SIZE` above `1048576`. `ADMIN_PPROF` with an `ADMIN_ADDR` that is not loopback was
  already refused, now with exit code `2` like the rest.
* A graceful stop lets the deliveries in flight finish, up to 90% of `SHUTDOWN_TIMEOUT`. With a backend
  that hangs, a stop can now take 13.5 s with the defaults instead of ending at once: the supervisor's
  stop timeout must be longer than `SHUTDOWN_TIMEOUT` (`docker stop` allows 10 s unless told otherwise).
* The systemd unit does not start without `/etc/wal-ingestor/wal-ingestor.env`. Without it the engine ran with no
  `SINK_URL`: it accepted messages and threw them away.
* A request that arrives too slowly gets a `408 read_timeout`, which says that trying again makes sense, instead of
  a `400`. An unsupported `Transfer-Encoding` gets a `400` instead of a `501`.
* `RATE_LIMIT_PER_MINUTE` counts an IPv6 client by its /64 network. One customer owns all its addresses, so
  counting them one by one was no limit.
* New warnings: white space around `WEBHOOK_SECRET`, a proxy that hides its clients from the rate limit (it sends
  `address:port`, for instance), a `TRUSTED_PROXIES` that trusts everybody. A data file that disappears from
  `processing/` before it was finished is logged as an error. Every log line names files without their directory.
* CI also checks what only Windows compiles, and starts the systemd unit and the image and sends a message through
  them. A release moves `latest`, `3` and `3.1` only after its image has been seen to run.

### Fixed

* **Lost messages with `SINK_PROBE_URL` (v3.0.0 to v3.0.2).** When the engine gave up on a message on the word of
  the probe, it could remove the file without having read the rest of it. A log line with `evidence=probe`, or
  `probe` in `given_up_evidence`, tells whether it may have happened to you
  (`TestProcessor_GivingUpByProbeKeepsTheRestOfTheFile`). A file is now removed only after it was read to its end.
* A good message could go to `failed/` when an outage ended between its last failure and the evidence that the
  backend was up. It is now sent once more after the evidence (`TestProcessor_TheEndOfAnOutageCostsNoMessage`).
* Two messages of a file that failed every time, close to each other, hid each other: neither was given up on, and
  the file waited for ever (`TestProcessor_GivesUpOnSeveralMessagesOfOneWindow`,
  `TestProcessor_LooksForEvidencePastAnotherFailure`).
* A probe that answers `2xx` during an outage cost every message that was alone in its file. Its word now counts
  only once after each real delivery (`TestProcessor_ProbeIsNotBelievedTwiceWithoutADelivery`).
* With the disk full the engine stopped for good, even after the backend came back: it needed room for a
  checkpoint before it could remove a delivered file, and removing files was the only way to make room
  (`TestProcessor_FullDiskStillFinishesAndRemovesFiles`, `TestWriter_KeepsMinFreeOnTheDisk`).
* Every graceful restart delivered again up to `WORKERS x SINK_CONCURRENCY` messages the backend already
  had (`TestServe_GracefulRestartRepeatsNothing`).
* Most senders never saw a `413`, nor any other refusal of a large body: the connection was closed with data still
  arriving, which resets it, and the sender found a broken connection that looked worth retrying
  (`TestRefusals_ReachASenderThatWritesFirst`).
* The log quoted what it should not: the start of a request whose headers cannot be parsed, with its URL, its
  signature and part of its body; and, in `failed/*.bad` too, up to 4 KiB of what a destination answers when it
  does not speak HTTP, which can be the message itself (`TestHeaderErrors_DoNotLogTheRequest`,
  `TestHTTP_ErrorsAreBoundedAndDoNotQuoteTheAnswer`, `TestRun_LibrariesDoNotLogWhatTheyQuote`).
* A client that stalled its upload during a stop made the exit code `1`
  (`TestServe_StalledUploadDoesNotFailTheStop`).
* `SINK_PERMANENT_STATUSES=` means that no status is permanent, but the defaults were applied
  (`TestNewSink_EmptyPermanentStatusesMeansNone`).
* An HTTP/2 connection to the backend dropped without notice kept failing every delivery for over a minute
  (`TestHTTP_ReplacesASilentlyDroppedHTTP2Connection`). Connecting to the backend counts against `SINK_TIMEOUT`.
* A rotated file that could not be moved to `processing/` held back every later one
  (`TestSpool_StuckHandoffDoesNotHoldTheOthers`).
* A `.bad` file archived while the engine was stopped, as the README allows, could keep it from starting again. A
  stop now leaves no `.bad.txn` behind, and a leftover one without its `.bad` is harmless
  (`TestProcessor_NoJournalOutlivesAnAttempt`, `TestRecover_ArchivedDeadLettersDoNotStopTheStart`).
* The engine refused to start in three more cases: after an operator removed a quarantined file whose
  dead letters were never confirmed, below a read-only root without directory fsync such as squashfs, and
  with some leftovers of v1 in `processing/`.
* After a killed process and a power cut in a row, a file could stay in the backlog for ever with a checkpoint
  ahead of it (`TestSpool_RecoverFlushesAFileBeforeItsLinesAreDelivered`).
* `backlog_oldest_seconds` was the age of the file, which on a quiet engine is opened hours before its first
  message: that message set off the alert at once. It is now the age of the message
  (`TestSpool_OldestAgeIsThatOfTheMessages`).
* On Windows, what a failed commit had written could not be cut off, so messages answered with a `503` were
  delivered as well (`TestWriter_CutsOffAFailedCommit`); and a program that held a checkpoint open for an instant,
  such as an antivirus, made the whole file wait (`TestWindowsRemoveDurableWaitsForAShortHold`).
* `ingestor healthcheck -h` exits with 0.

## v3.0.2 — 2026-12-29

A security and correctness patch. No changes to the on-disk formats or the HTTP contract.

### Security

* Go 1.26.12 is the minimum toolchain. 1.26.11 carries five standard-library vulnerabilities reachable
  from the sink client, `healthcheck` and the admin listener: GO-2026-7037, GO-2026-7039, GO-2026-7049,
  GO-2026-7051 and GO-2026-7052. The binaries and the image of v3.0.1 were built with it: upgrade.
* Dependencies upgraded: Fiber v3.8.0, fasthttp v1.83.0 (request trailers are no longer read as headers)
  and `golang.org/x/net` v0.65.0.
* Delivery and probe errors quoted the whole `SINK_URL`, or the `Location` of a redirect, in the log and
  in `failed/*.bad`. A token in the path or the query ended up there. They now name only the scheme and
  host. An invalid `SINK_URL` is no longer echoed at startup either.
* `.env` files are excluded from the Docker build context.
* CI also runs once a week, so a vulnerability published after the last push is noticed.

### Fixed

* A message rejected for good behind one that stalled the file was appended to `failed/<file>.bad` a
  second time when the file was retried, without any crash involved
  (`TestProcessor_PostponedFileDeadLettersOnce`).
* `dead_lettered` counted such a message once per retry, so it kept climbing during an outage. It now
  counts a message when its record becomes durable.
* The engine refused to start when `DATA_DIR` was below a directory its user can cross but not read,
  such as a `0711` home (`TestMkdirAllDurable_UnreadableAncestor`).
* `WEBHOOK_SIGNATURE_HEADER`, `WEBHOOK_TIMESTAMP_HEADER` and `PROXY_HEADER` are checked at startup. A
  value that is not a header name used to answer `401` to every webhook, or to rate-limit the proxy
  instead of the client, with no explanation.

### Changed

* `make clean` removes only the build output. It also deleted `./data`, the default spool, with any
  message not delivered yet; that is now `make clean-data`.
* The release workflow publishes the image only after the tag and changelog checks pass.
* README: every `503` reason, safe handling of `failed/`, a replay command that works for messages of
  any size and stops on a refusal, and complete systemd steps.

## v3.0.1 — 2026-12-02

* Fix the Linux lint failure that blocked the `v3.0.0` GitHub release and container image. The two
  reviewed Unix filesystem calls have local `G304` justifications for engine-owned spool paths;
  file creation and directory synchronization behave as before.
* The release procedure requires a green CI run on the exact commit before pushing the version tag.
* `v3.0.0` remains available as a Go module at its original tag. Use `v3.0.1` for the packaged
  release. No changes to the on-disk formats or the v3 configuration, HTTP, or metrics contracts.

## v3.0.0 — 2026-12-01

The first release after v2.2.0. It closes the eighteen findings of the v2.2.0 review (`H-01` to
`H-18`) without changing the on-disk formats, fixes one more delivery bug found while preparing the
release, and makes every build identifiable. It is a **major** release because HTTP, configuration,
metric, deployment and module-path contracts changed: read
[Upgrading from v2](docs/upgrading.md#upgrading-from-v2) before deploying. A v2.x data directory is picked
up as it is.

### Breaking changes at a glance

* The Go module path is `github.com/okzgn/wal-ingestion-engine-go/v3`
  (`go install github.com/okzgn/wal-ingestion-engine-go/v3/cmd/ingestor@v3.0.0`).
* Startup refuses settings v2 accepted: `MAX_BATCH_BYTES` below `MAX_MESSAGE_SIZE+1` (for example an
  explicit `1MiB` with the default 1 MiB body), `MAX_BODY_MEMORY` below `2*MAX_MESSAGE_SIZE+1`, `Host`
  in `SINK_HEADERS`, and control characters in `SINK_AUTHORIZATION`.
* The Docker image binds the admin listener to `127.0.0.1:9090` and exposes only `8080`: an HTTP
  health probe from outside the container stops working. Use the exec probes `ingestor healthcheck`
  and `ingestor healthcheck -ready`, or set `ADMIN_ADDR` explicitly.
* `503 ack_timeout` is indeterminate (the message may still be stored); `503 ack_not_queued` is new.
  Refused bodies are no longer drained.
* `accepted` counts messages confirmed in the WAL; `http_ack_ok` counts `200` responses.
* `MAX_LINE_ATTEMPTS` gives up only on evidence produced after the failure, and `MAX_FILE_ATTEMPTS`
  counts only consecutive delivery stalls on the same line.

### Fixed: found while preparing the release

* While the engine looked for evidence to give up on a stuck message (`MAX_LINE_ATTEMPTS`), a
  neighbouring line that can never be delivered (invalid JSON, invalid UTF-8, torn, or longer than
  the 16 MiB line limit) was sent to the destination when its dead letter could not be made durable
  (`failed/` full or unwritable). The write error only left an inner `switch`, so the line was
  offered as if it were the evidence; an oversized one went out as its first 16 MiB. The attempt now
  stops, keeps the file and the checkpoint, and never offers such a line to the sink
  (`TestProcessor_EvidenceNeverDeliversAnUnwritableInvalidLine`).

### Added

* `ingestor healthcheck -ready` probes `/readyz`, so a container whose admin listener stays on
  loopback can still have a readiness probe (Kubernetes `exec`).
* `ingestor version` (also `-version`/`--version`) prints the version, commit, Go version and
  platform. The same data is logged in a new `starting` line, added to the `ready` line, and served
  as a `build` object in `/debug/vars`. Release builds stamp it with `-ldflags -X`; other builds use
  what the Go toolchain records (module version or VCS tag, and commit).
* Release workflow (`.github/workflows/release.yml`): a `v*` tag runs the whole CI on the tagged
  commit, then publishes Linux (amd64, arm64) and Windows (amd64) archives with `SHA256SUMS`, and a
  multi-arch image to `ghcr.io` with SBOM and provenance attestations. Release notes come from this
  file; a tag with a hyphen is a pre-release and never moves `latest`.
* The Dockerfile cross-compiles from the build platform (no emulation for `arm64`), accepts
  `VERSION`/`REVISION` build arguments and sets the OCI image labels.

### Changed: internal

* `Processor.ProcessFile` was one 600-line function whose state lived in closures; it is now an
  `attempt` type with one method per step, and the classification of lines that can never be
  delivered exists once instead of three times. Behaviour is unchanged apart from the fix above and
  one stricter rule: an earlier dead-letter durability error is never cleared by a later successful
  write.

### Fixed: correctness and durability

* A job that does not fit in the current WAL batch can no longer overwrite another pending job: every
  admitted receipt is resolved exactly once and its reservation is released (`H-08`, `H-11`).
* Checkpoints are confirmed (file and directory) before a resumed slot authorizes cleanup; a readable
  slot left by a failed `Sync` is no longer treated as durable (`H-05`, `H-07`).
* Pending dead-letter decisions survive a failed `.bad` append, so a resume does not call the sink
  again for a line that was already decided (`H-05`).
* Dead-letter journals are named `.bad.txn`, are synced before retirement, and are re-synced when a
  previous truncation did not confirm its `Sync` (`H-06`).
* A `.done.delete` v1 marker never removes the `.list`; a valid `.done` prefix is imported only when
  every claimed line is valid JSON/UTF-8, otherwise the file is reprocessed (`H-06`).
* `failed/` uses an atomic snapshot with explicit reservations: an external delete drops a stale
  local over-estimate instead of keeping admission at `503` (`H-12`).
* Rotated files are registered in the backlog before entering the WAL handoff channel (`H-17`).
* Startup failures after the WAL opens keep the spool lock until the writer really stops; admin
  shutdown closes active connections when its deadline expires (`H-15`).
* `SINK_AUTHORIZATION` is validated as an HTTP header value at startup; `healthcheck` returns 2 for a
  malformed host; `server.New` rejects incompatible timestamp overrides (`H-16`, `H-18`).
* `validPprofSeconds` applies only to pprof, so health and metrics ignore `?seconds=`, and bodies are
  read directly without a `CopyN` buffer outside `MAX_BODY_MEMORY` (`H-03`, `H-10`).
* HMAC freshness compares integer seconds against `now ± tolerance`; an extreme timestamp can no
  longer saturate a duration and wrap into the accepted window (`H-01`).
* Non-UTF-8 bodies get `400 invalid_json` before the WAL; a historical line that is not UTF-8 is
  preserved byte for byte in `.bad` instead of being sent as replacement-character JSON (`H-09`).
* Dead-letter appends are journalled (`.bad.txn`): an interrupted append is truncated to its last
  durable offset, and the checkpoint is saved only after the journal is retired (`H-05`, `H-06`).
* A processed file passes through a reserved `.list.gc` name; its final checkpoint is durable
  before cleanup starts, and a retry resumes from the names that exist (`H-05`).
* Quarantine publishes a durable marker first and resumes partial transitions after a restart (`H-07`).
* `MAX_FILE_ATTEMPTS` counts only consecutive delivery stalls on the same line; operational
  failures use a separate backoff and never quarantine a file (`H-06`).
* Checkpoint saves verify full writes, file syncs and the first directory publication; a real read
  error is no longer treated as offset zero (`H-07`).
* `MAX_BATCH_BYTES` is a disk-byte ceiling including record terminators, validated before `int`
  conversion and capped at 64 MiB; the default is `1048577` so a 1 MiB body still fits (`H-11`).
* The WAL copies admitted payloads and uses a receipt, so a caller may reuse its buffer after any
  result; admission and shutdown share one exclusion point (`H-08`).
* A panic in a request, preflight or custom sink is isolated; it cannot kill the process or become
  delivery evidence (`H-18`).

### Changed contracts

* `503 ack_timeout` is **indeterminate** (the message may still commit), not a refusal. A deadline
  that expired before admission is `503 ack_not_queued`. `accepted` now means confirmed in the WAL;
  `http_ack_ok` counts selected `200`s.
* Refused bodies are not drained: the server sets `Connection: close` and returns immediately.
  Clients that were already transmitting may see a reset instead of the status (`H-02`).
* `MAX_BODY_MEMORY` now covers raw body plus compaction scratch and therefore needs at least
  `2*MAX_MESSAGE_SIZE+1`; `MAX_BATCH_BYTES` needs at least `MAX_MESSAGE_SIZE+1` (`H-10`, `H-11`).
* `SINK_HEADERS` rejects reserved `Host` as well as `Idempotency-Key`/`X-Delivery-Id`, and applies
  the transport's control-character rules (`H-16`).
* Giving up requires evidence produced after the failure: a later real delivery or a same-origin
  `SINK_PROBE_URL` probe; earlier successes and other files do not count (`H-04`).
* Backlog accounting is one registry from handoff onward; `handoff_pending_bytes`,
  `backlog_unknown_time_files` and a per-instance `/debug/vars` were added (`H-12`, `H-17`).
* Shutdown uses one deadline (HTTP 60%, WAL 85%, then workers/spool), releases `spool.lock` only
  after real writers stop, and keeps a finalizer on timeout (`H-15`).

### Added and deployment

* `SINK_PROBE_URL` (empty by default).
* `ingestor healthcheck [-admin-addr addr]`, with IPv4/IPv6 fallback, no proxy and no redirects.
* pprof requires a loopback listener, has a bounded `seconds`, and no longer exposes `cmdline`;
  admin responses have a write deadline (`H-03`).
* systemd `WorkingDirectory` and `.env.example` no longer pin a relative `DATA_DIR` (`H-14`).
* Docker admin binds loopback, `/data` is `0700`, only `8080` is exposed, and base images are pinned
  by tag and multiarch digest (`H-03`, `H-18`).
* File-name formatting/parsing moved to `internal/walfile`; signature schemes to
  `internal/signature`; the global `G304` lint exclusion was removed (`H-18`).

### Verification

Existing package tests, the power-loss and graceful-shutdown end-to-end tests, and the new
targeted tests for HMAC boundaries, UTF-8, batch accounting, journals, backlog naming, healthcheck
precedence, evidence search and link-time version stamping pass on Windows; Linux CI covers the
same suite with `-race`. Not verified: a physical power cut on dedicated hardware.

## v2.2.0

A second review, this time with measurements against the real binary: one way left to lose an
acknowledged message, a delivery path far slower than ingestion, and several places where the
engine waited for a restart or for an operator instead of recovering by itself.

**Two defaults change behaviour** (see "Changed"): messages of a file are delivered concurrently,
and a message the backend keeps failing on is eventually dead-lettered.

### Fixed: data loss

* `MAX_MESSAGE_SIZE` above 16 MiB acknowledged messages that the delivery side then cut to their
  first 16 MiB in `failed/`. The setting is now capped at 16 MiB at startup, and an oversized line is
  never truncated again: it is streamed whole to `failed/<file>.bad`, whatever its size.

### Fixed: reliability

* A rotated file that could not be moved to `processing/` stayed in `ingestions/` until the next
  restart, undelivered and invisible to the backlog limit. The move is now retried in the background
  with backoff, in rotation order, and the file counts as backlog meanwhile (`handoff_pending`).
* A processed file that could not be removed left the backlog while staying on disk. Its removal is
  now retried, without redelivering anything and without counting as a failed attempt.
* `MAX_FILE_ATTEMPTS` counted every postponement, so a file that advanced between failures during a
  long, flapping outage ended up quarantined. It now counts consecutive failures on the same message.
* A body larger than the limit was refused by closing the connection while the client was still
  sending, which the client often saw as a reset instead of the `413`. The refused body is now read
  and discarded (bounded) before the connection is closed.
* A file is never deleted unless every line read from it is accounted for (a defensive check).

### Changed

* **`SINK_CONCURRENCY` (default 8): the messages of a file are delivered concurrently.** A file used
  to go out one message at a time, so the drain rate was `WORKERS ÷ backend latency` whatever the
  load: 160 msg/s against a 20 ms backend while ingesting 25,000 req/s. It is now ~1,100 msg/s with
  the defaults. The checkpoint is still a contiguous prefix of the file, and a transient failure in
  the middle of the window repeats nothing while the process lives. After a crash up to
  `CHECKPOINT_INTERVAL - 1 + SINK_CONCURRENCY` lines per in-flight file can be delivered again (it was
  `CHECKPOINT_INTERVAL - 1`). **In-order delivery now needs `WORKERS=1` and `SINK_CONCURRENCY=1`.**
  A custom `Sink` must be safe for concurrent use.
* **`MAX_LINE_ATTEMPTS` (default 10): a message that keeps stalling its file is given up on.** A
  message the backend answered `500` to every time stalled its file for ever. After it has stalled the
  file that many times in a row, the next failure dead-letters it (reason `gave up: ...`), but only if
  another message got through in that same attempt; one line is sent as a probe when needed. A backend
  that is down never dead-letters anything. `MAX_LINE_ATTEMPTS=0` restores the old behaviour.
* Request bodies are read by the handler, after being admitted against `MAX_BODY_MEMORY` (default
  256 MiB), instead of being buffered by the server before any check: up to `MAX_CONNECTIONS ×
  MAX_MESSAGE_SIZE` (10 GB with the defaults) could be held before a single signature was verified.
  A chunked body is cut off one byte past the limit. Ingestion throughput is unchanged.
* `WEBHOOK_SIGNATURE_HEADER` defaults to the header of the chosen scheme (still `X-Signature-256`
  for `generic`).
* Boolean flags work without a value (`-admin-pprof`). A size that overflows is reported instead of
  wrapping around.

### Added

* `WEBHOOK_SIGNATURE_SCHEME`: `github`, `stripe` and `slack` besides `generic`, each with its own
  headers, signed payload and (stripe, slack) timestamp tolerance. Checked against the documented
  examples of GitHub and Slack.
* `SINK_KEY_JSON_POINTER`: the sender's own event id becomes the `Idempotency-Key`, so the backend
  can also discard an event the sender delivered twice. `X-Delivery-Id` always carries the engine key.
* `MAX_FAILED_BYTES`: shed load while `failed/` is over a limit (off by default).
* Metrics to alert on: `backlog_oldest_seconds`, `files_postponed`, `stalled_lines`, `given_up`,
  `failed_bytes`, `handoff_pending`.
* Windows: renames between spool directories are written through to disk.
* Tests: a power-loss simulation that rebuilds the disk from what had been fsynced; the
  graceful-shutdown end-to-end test now also runs on Windows; `fsutil` is covered.
  `loadgen -sink-addr` runs a backend with a fixed latency and reports the drain rate.
* `SECURITY.md`; Dependabot for Go modules, CI actions and Docker images.

### Security

* Go 1.26.11 is the minimum toolchain: 1.26.10 carries GO-2026-6859 (`net/http`), reachable from the
  sink client and the admin listener. Dependencies upgraded (Fiber v3.7.0, fasthttp v1.80.0).
* CI actions are pinned to commits and `govulncheck` to a version.

## v2.1.0

Production-readiness review: two bugs that broke the documented guarantees, a vulnerable
toolchain, the CI that v2.0.0 announced but did not ship, and a round of operational hardening.

### Fixed: data loss

* The HTTP sink no longer follows redirects. A `301`/`302`/`303` turned the `POST` into a body-less
  `GET`, and a `200` on that `GET` counted as a delivery the destination never received. A `3xx` is now
  a transient error until `SINK_URL` is fixed.
* A dead letter that cannot be written or fsynced no longer vanishes. The data file is kept, the
  checkpoint stays before the rejected line and the file is retried, instead of being deleted after a
  warning.
* A line longer than the current `MAX_MESSAGE_SIZE` is still delivered whole: the reader has its own
  16 MiB limit. Lowering the limit with a backlog on disk used to truncate those messages to a 4 KiB
  preview in `failed/`. A line above the reader's limit keeps its first 16 MiB in the dead letter.

### Changed

* `401`, `403`, `404`, `405` and every other non-payload failure from the destination are transient:
  a credential rotation or a deploy no longer dead-letters a whole backlog. Only `400`, `413`, `415`
  and `422` are permanent by default (`SINK_PERMANENT_STATUSES`).
* An environment variable set to the empty string counts as set: `ADMIN_ADDR=` disables the admin
  listener, as documented.
* Listeners are bound before the data directory is locked, so a busy port fails fast and cleanly.
* The shutdown sequence fits within `SHUTDOWN_TIMEOUT`; it could overrun it by up to 3 s.
* Data directories are created `0700` and WAL, checkpoint and dead-letter files `0600`.
* `/debug/vars` no longer publishes `cmdline`. The admin server has read and idle timeouts.
* The rename and directory fsyncs of a rotation run on their own goroutine, in order, so they never
  delay the next group commit; only the directories that changed are fsynced.
* Repeated `message not persisted` / `request failed` log lines are throttled to one per second, with
  a count of the suppressed ones.
* The sink keeps as many idle connections as there are workers and honours `HTTP_PROXY`; the backlog
  byte counter is read without a lock; invalid JSON is refused with `400` even while the backlog is
  full; JSON is parsed once per request instead of twice.

### Added

* `SINK_AUTHORIZATION` and `SINK_HEADERS` (environment only) for destinations that need credentials;
  credentials inside `SINK_URL` are rejected because they would end up in logs.
* `TRUSTED_PROXIES` / `PROXY_HEADER`: behind a reverse proxy the per-client rate limit keyed on the
  proxy's IP, which made it a global limit. `X-Forwarded-For` is only believed from the listed proxies.
* GitHub Actions CI: gofmt, vet, race tests on Linux and Windows, golangci-lint, govulncheck and the
  Docker build. `make check` runs the same locally.
* A regression test for every item above (`docs/regressions.md`).

### Security

* Go 1.26.10 is the minimum toolchain: 1.26.0 had 28 known standard-library vulnerabilities reachable
  from this code. Dependencies upgraded (Fiber v3.6.1).
* The systemd unit gains the usual sandboxing directives, a `0700` state directory and `UMask=0077`.

## v2.0.0

A hardening release. It fixes every way v1 could acknowledge or delete data it had not delivered.
**Breaking changes:** see [Migrating from v1](docs/upgrading.md#migrating-from-v1) (entry point, default port, data
directory layout, checkpoint format, Go module path, Go 1.26).

### Fixed: data loss

* A downstream error no longer deletes the rest of the file. The checkpoint stays *before* the failed
  line, the file is kept and retried with backoff.
* Pretty-printed (multi-line) JSON is compacted to one line instead of being acknowledged and dropped.
  Empty and invalid bodies are `400`, oversized bodies `413`; none is acknowledged with `200` any more.
* A line larger than the reader's limit no longer aborts its whole file, and no code path truncates a
  data file (`os.Create` on the failure path is gone).
* Disk errors (`write`/`fsync`) are propagated: every message of the batch gets `503` instead of `200`.
* Invalid, oversized or torn lines go to `failed/<file>.bad` instead of the log only.

### Fixed: reliability

* Failing to create the next WAL file degrades the writer (`503`, `/readyz` fails) and recovers by
  itself, instead of `log.Fatalf`.
* Startup recovery is sequential and queue entries are deduplicated: no file can be processed twice
  concurrently. An instance lock prevents two processes sharing a data directory.
* Checkpoints are two checksummed slots; a torn write can't lose progress or skip lines.
* Shutdown is bounded (`SHUTDOWN_TIMEOUT`), workers checkpoint on cancel, HTTP idle connections time out,
  and the final log line no longer claims "without data loss" regardless of the situation.
* Directory entries are fsynced after creating or renaming WAL files (Unix).
* File names sort chronologically across restarts; leaked handles and orphan checkpoints are gone.

### Added

* HMAC-SHA256 signature verification with optional anti-replay timestamp; per-IP rate limit; refusal of
  compressed bodies (decompression bombs).
* Real backpressure: in-flight byte budget, backlog byte limit, `Retry-After`.
* `Sink` interface with a `Noop` and an `HTTP` forwarder (`Idempotency-Key`, transient/permanent
  classification), per-message retries with exponential backoff and jitter.
* Configuration through validated environment variables and flags.
* Admin listener: `/healthz`, `/readyz`, `/debug/vars` (expvar metrics), opt-in pprof. Structured logging
  with `log/slog`.
* Dockerfile (distroless, non-root, `healthcheck` subcommand), hardened systemd unit, Makefile, CI
  (gofmt, vet, race tests on Linux and Windows, golangci-lint, govulncheck).
* Unit tests per package, a fuzz test, and end-to-end tests that crash the real binary with `kill -9`.

### Performance

* Adaptive group commit (no more 100 ms flush ticker, one `write` + one `fsync` per batch): single
  connection 10 → ~1,750 req/s (p50 100 ms → 0.5 ms), 64 connections 632 → ~37,700 req/s.
  See `docs/benchmarks.md`.

### Security

* Dependencies upgraded (`golang.org/x/net`, `x/text`, `x/crypto`, `x/sys`, `fasthttp`): no known
  module vulnerabilities per `govulncheck`.

## v1.1

Initial public version (single `ingestor.go`).
