# Regressions

The bugs found so far, by the review that found them, and the test that keeps each one from coming back.

## Original code (v1)

Reproduced against commit `71af138`; fixed by the redesign of v2.0.

| ID | Scenario | Original behaviour | Expected behaviour | Test |
|---|---|---|---|---|
| C2 | `POST` with multi-line JSON (`{\n "id": 2\n}`) | `200`, the message is dropped at processing time | `200` and **one** valid JSON line is delivered | `TestHandler_MultilineStoredAsOneLine` |
| C2 | `POST` with `not json` or an empty body | `200`, silently dropped | `400` | `TestHandler_InvalidBodyIs400` |
| C1 | Sink fails on line 3 of 6 | File deleted; lines 4–6 lost; checkpoint = 3 | File and checkpoint kept; all 6 delivered once the sink recovers | `TestWorker_SinkFailureKeepsFileAndCheckpoint` |
| C3 | 3 MB `POST` | `200`; `token too long`; `os.Create` truncates the file to 0 B (Windows) | `413` | `TestHandler_Oversize413` |
| C3 | Huge line inside a file | Aborts the whole file | Only that line goes to `failed/*.bad` | `TestLineReader_OversizeLineQuarantined` |
| C4 | `Sync`/`Flush` return an error | ACK `200` regardless | Every pending message gets `503` | `TestWriter_SyncErrorNacksAll` |
| A2 | The next file cannot be created | `log.Fatalf` (the process dies) | Degraded state, `503`, automatic recovery | `TestWriter_OpenFailureDegradesAndRecovers` |
| A1 | Start with files in both `ingestions/` and `processing/` | Race: a file can be queued twice | Each file is processed exactly once | `TestSpool_RecoverNoDuplicates` |

## Production review (v2.1)

Findings of the v2.0 review, reproduced before being fixed.

| ID | Scenario | v2.0 behaviour | Expected behaviour | Test |
|---|---|---|---|---|
| R1 | `SINK_URL` answers `301`/`302` | The `POST` becomes a body-less `GET`; a `200` counts as delivered | The redirect is never followed; a `3xx` is a transient error | `TestHTTP_RedirectIsNotFollowed` |
| R2 | `failed/` cannot be written | A warning is logged, the file is deleted and the rejected line vanishes | File kept, checkpoint before the line, retried later | `TestProcessor_UnwritableDeadLetterKeepsFile` |
| R3 | `MAX_MESSAGE_SIZE` lowered with a backlog on disk | Messages accepted earlier are truncated to 4 KiB in `.bad` | Delivered whole; the reader has its own 16 MiB limit | `TestProcessor_LinesAboveMessageSizeAreStillDelivered` |
| R4 | Backend answers `401`/`404` during a deploy or a token rotation | All traffic goes to `failed/*.bad` without retry | Transient: retried; only `400`/`413`/`415`/`422` are permanent | `TestHTTP_StatusClassification` |
| R5 | `RATE_LIMIT_PER_MINUTE` behind a reverse proxy | Every request shares the proxy's IP: a global limit | Per client with `TRUSTED_PROXIES`; `X-Forwarded-For` ignored without them | `TestHandler_RateLimitKeysOnClientBehindTrustedProxy` |
| R6 | `ADMIN_ADDR=` through the environment | The default value is applied | The admin listener is disabled | `TestLoad_EmptyEnvCountsAsSet` |
| R7 | Busy port at start | The lock is taken and `DATA_DIR` touched before failing | Fails before touching the data directory | `TestServe_BusyPortFailsBeforeTouchingData` |
| R8 | Invalid body while the backlog is full | `503` (looks like the engine's fault) | `400` (the sender's fault) | `TestHandler_InvalidJSONIsRefusedEvenWithFullBacklog` |

## Second review (v2.2)

Findings of the v2.1 review. R9, R10 and R14 were reproduced against the real binary before being fixed.

| ID | Scenario | v2.1 behaviour | Expected behaviour | Test |
|---|---|---|---|---|
| R9 | `MAX_MESSAGE_SIZE=32MiB`, 20 MiB `POST` | `200`, never delivered, cut to its first 16 MiB in `.bad` | The setting is refused at startup; an oversized line is dead-lettered whole | `TestLoad_Errors`, `TestMessageLimitNeverExceedsTheReaders`, `TestProcessor_OversizeLineIsDeadLetteredWhole` |
| R10 | 20,000 messages, backend answering in 20 ms | Delivered at 160 msg/s: one message of a file at a time | Concurrent within the file; checkpoint stays a contiguous prefix | `TestProcessor_ConcurrentDeliveryIsFaster`, `TestProcessor_CheckpointIsContiguousPrefix`, `TestProcessor_TransientFailureMidWindowLosesNothing`, `TestProcessor_RedeliveryAfterCrashIsBounded` |
| R11 | The move of a rotated file to `processing/` fails | File left in `ingestions/` until a restart, outside the backlog | Retried in the background, in order, counted as backlog | `TestSpool_ReadyRetriesFailedHandoff` |
| R12 | A processed file cannot be removed | Leaves the backlog, stays on disk until a restart | Removal retried, nothing redelivered, never quarantined | `TestRunner_RetriesRemovalWithoutRedelivery` |
| R13 | `MAX_FILE_ATTEMPTS` during a flapping outage | A file that advances between failures is quarantined | Only consecutive failures on the same message count | `TestRunner_FileAttemptsResetOnProgress` |
| R14 | Backend answers `500` to one message, every time | Its file is stalled for ever | Dead-lettered after `MAX_LINE_ATTEMPTS`, on evidence that the backend is up; never during an outage | `TestProcessor_PoisonLineIsDeadLetteredWhenSinkIsAlive`, `TestProcessor_NeverGivesUpWhileSinkIsDown` |
| R15 | Many connections sending bodies at the limit | Up to `MAX_CONNECTIONS × MAX_MESSAGE_SIZE` buffered before any check | Bodies admitted against `MAX_BODY_MEMORY`; chunked bodies cut at the limit | `TestBody_MemoryBudgetSheds503`, `TestBody_ChunkedOversizeIs413`, `TestBody_StalledBodyReleasesItsReservation` |
| R16 | `-admin-pprof` | `flag needs an argument` | Enables it | `TestLoad_BooleanFlagNeedsNoValue` |
| R17 | `MAX_BACKLOG_BYTES=99999999999GiB` | Wraps around; reported as "must not be negative", or accepted | "size too large" | `TestParseSize` |
| R18 | A crash that loses the page cache (power loss) | Not covered: `kill -9` keeps the page cache | Everything acknowledged survives; the torn tail is dead-lettered | `TestPowerLoss_AcknowledgedMessagesSurvive` |

## Release review (v3.0)

Found while preparing v3.0.0, after the remediation of the v2.2 review (H-01 to H-18).
Reproduced by the test before being fixed.

| ID | Scenario | Behaviour before | Expected behaviour | Test |
|---|---|---|---|---|
| R19 | A message stalls its file `MAX_LINE_ATTEMPTS` times; while the engine looks for evidence, the next line is invalid JSON, invalid UTF-8, torn or oversized, and `failed/` cannot be written | The write error only left an inner `switch`: the invalid line (an oversized one cut to its first 16 MiB) was delivered to the destination as if it were the evidence | The attempt stops; file and checkpoint are kept; nothing invalid reaches the destination | `TestProcessor_EvidenceNeverDeliversAnUnwritableInvalidLine` |

## Pre-production review (v3.0.2)

Findings of the v3.0.1 review. Each test failed before the fix.

| ID | Scenario | v3.0.1 behaviour | Expected behaviour | Test |
|---|---|---|---|---|
| R20 | A message is rejected for good behind one that stalls the file; the file is postponed and retried | Its dead letter is appended twice, and `dead_lettered` grows on every retry | One record, counted once | `TestProcessor_PostponedFileDeadLettersOnce` |
| R21 | `SINK_URL` carries a token in the path or query and a delivery fails | The whole URL is logged and stored in `.bad` | Only the scheme and host appear | `TestHTTP_ErrorsDoNotLeakTheURL` |
| R22 | An invalid `SINK_URL` with a password | Echoed in the startup error | The setting is named, the value is not shown | `TestLoad_InvalidSinkURLIsNotEchoed` |
| R23 | A header-name setting with a typo (`X-Name:`) | Accepted; it never matches a request | Refused at startup | `TestLoad_InvalidHeaderNamesAreRefused` |
| R24 | An ancestor of `DATA_DIR` can be crossed but not read (`0711`) | Startup fails | It starts; an entry the engine may have created is still confirmed | `TestMkdirAllDurable_UnreadableAncestor` |

## Second pre-production review (v3.1.0)

Findings of the v3.0.2 review. R33 to R35 were reproduced by simulation: random files, crashes and faults at every
operation on the disk, and outages that end at any instant.

| ID | Scenario | v3.0.2 behaviour | Expected behaviour | Test |
|---|---|---|---|---|
| R25 | The disk fills up while the backend is down, then the backend comes back | No file can be finished without room for its checkpoint, so none is removed: stuck until somebody frees space | Files are finished and removed; the log also keeps `MIN_FREE_BYTES` free | `TestProcessor_FullDiskStillFinishesAndRemovesFiles`, `TestWriter_KeepsMinFreeOnTheDisk` |
| R26 | Graceful restart with deliveries in flight | They are aborted and delivered again by the next start | They finish within the shutdown budget | `TestServe_GracefulRestartRepeatsNothing`, `TestRunner_ShutdownLetsDeliveriesInFlightFinish` |
| R27 | `SINK_PERMANENT_STATUSES=` | The default statuses are applied | No status is permanent | `TestNewSink_EmptyPermanentStatusesMeansNone` |
| R28 | An HTTP/2 connection to the backend is dropped without notice | Every delivery times out for over a minute | A ping finds out and the connection is replaced | `TestHTTP_ReplacesASilentlyDroppedHTTP2Connection` |
| R29 | One rotated file cannot be moved to `processing/` | Every later one waits behind it | The others are handed over | `TestSpool_StuckHandoffDoesNotHoldTheOthers` |
| R30 | A quarantined file with unconfirmed dead letters is taken away by the operator | The next start fails | The journal is settled by the quarantine | `TestSpool_QuarantineSettlesTheDeadLetterJournal` |
| R31 | `DATA_DIR` below a read-only root without directory fsync | Startup fails | It starts | `TestMkdirAllDurable_AncestorWithoutDirectorySync` |
| R32 | v1 left a `.list.delete` and a `.list.done` | Startup fails on Linux | Both are swept | `TestRecover_LegacyMarkerWithEveryLeftover` |
| R33 | The engine gives up on a message on the word of the probe, with the rest of the file not read yet | The file is deleted: the rest is lost, acknowledged and never delivered (v3.0.0 to v3.0.2) | The scan goes on, and a file is deleted only after it was read to its end | `TestProcessor_GivingUpByProbeKeepsTheRestOfTheFile` |
| R34 | An outage ends between the last failure of a message and the evidence that the backend is up | The message, which was fine, goes to `failed/` | It is sent once more after the evidence | `TestProcessor_TheEndOfAnOutageCostsNoMessage` |
| R35 | Two messages within one delivery window fail every time | Neither is given up on; their file waits for ever | One at a time, with evidence from anywhere in the window | `TestProcessor_GivesUpOnSeveralMessagesOfOneWindow`, `TestProcessor_LooksForEvidencePastAnotherFailure` |
| R36 | `SINK_PROBE_URL` answers `200` during an outage | Every message that is alone in its file goes to `failed/` | One at most, until something is delivered again | `TestProcessor_ProbeIsNotBelievedTwiceWithoutADelivery` |
| R37 | A `.bad` file is archived with the engine stopped | A journal left behind makes every start fail | A stop leaves no journal, and one without its `.bad` is harmless | `TestProcessor_NoJournalOutlivesAnAttempt`, `TestRecover_ArchivedDeadLettersDoNotStopTheStart` |
| R38 | A commit fails half way, on Windows | Its lines stay in the file: messages answered `503` are delivered too, and the torn one goes to `failed/` | They are cut off | `TestWriter_CutsOffAFailedCommit` |
| R39 | An antivirus holds a checkpoint or a journal for an instant, on Windows | The whole file is postponed | The removal waits for it | `TestWindowsRemoveDurableWaitsForAShortHold` |
| R40 | A quiet engine gets its first message hours after opening the file | `backlog_oldest_seconds` jumps to those hours | It is the age of the message | `TestSpool_OldestAgeIsThatOfTheMessages` |
| R41 | The process is killed, a new one delivers what the old one had not flushed yet, and then the power goes | The checkpoint is ahead of its file, which stays in the backlog for ever | The file is flushed before its lines are delivered | `TestSpool_RecoverFlushesAFileBeforeItsLinesAreDelivered` |
| R42 | Slack registers its URL (`url_verification`) | It is stored and answered `OK`, and Slack refuses the URL | It is answered with the challenge | `TestHandler_SlackURLVerification` |
| R43 | A sender that writes its whole request before it reads is refused | The connection is reset; it never sees the `413` | The answer arrives, and the wait has a limit | `TestRefusals_ReachASenderThatWritesFirst`, `TestRefusals_DoNotWaitForEver` |
| R44 | A request has headers that cannot be parsed | Its URL, its signature and the start of its body are logged | Only the kind of error is | `TestHeaderErrors_DoNotLogTheRequest` |
| R45 | The destination does not speak HTTP, or answers out of turn | Up to 4 KiB of what it sent, maybe the message itself, go to the log and to `.bad` | They are left out | `TestHTTP_ErrorsAreBoundedAndDoNotQuoteTheAnswer`, `TestRun_LibrariesDoNotLogWhatTheyQuote` |
| R46 | A body arrives too slowly | `400`, which says not to try again | `408` | `TestBody_SlowIsNotMalformed` |
| R47 | An IPv6 client changes address inside its /64 network | It has no rate limit | It is one client | `TestRateLimit_CountsAnIPv6NetworkAsOneClient` |
| R48 | The proxy sends `address:port` | Every client shares one rate limit, and nothing says so | A warning does | `TestRateLimit_WarnsWhenTheProxyHidesTheClient` |
| R49 | `MAX_CONNECTIONS` is reached, or there are no file descriptors left | Connections are refused without a trace | They are logged and counted | `TestConnections_RefusalsAreVisible` |
| R50 | A client stalls its upload during a stop | Exit code `1` | `0` | `TestServe_StalledUploadDoesNotFailTheStop` |
| R51 | The systemd unit starts without its environment file | No `SINK_URL`: messages are accepted and thrown away | It does not start | CI: *it does not start without its settings* |
| R52 | A setting that has no effect or breaks something later (`COMMIT_LINGER` above `ACK_TIMEOUT`, credentials without `SINK_URL`, an `ENDPOINT` with a query) | Accepted | Refused at startup | `TestLoad_Errors`, `TestLoad_PprofNeedsALoopbackAddress` |
