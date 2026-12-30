# Operations

**English** · [Español](es/operations.md) · [Back to the README](../README.md)

How to know if the engine is well, and what to do if it is not.

## Is it well?

The admin server answers on port 9090, only from the same machine:

```bash
curl localhost:9090/healthz      # is it running?
curl localhost:9090/readyz       # can it accept messages? (503 = no)
curl localhost:9090/debug/vars   # all the metrics, in JSON
```

Where there is no `curl`, the program itself can ask. It exits with `0` if all is well, `1` if not, and `2` if you called it
wrong:

```bash
ingestor healthcheck
ingestor healthcheck -ready
```

It asks the address in `ADMIN_ADDR`. For another one, use `-admin-addr 127.0.0.1:9090`. It gives up after 3 seconds.

## What to alert on

| Metric | Alert if | What it means |
| :--- | :--- | :--- |
| `backlog_oldest_seconds` | It goes over a few minutes | **The most important one.** How long the oldest message has been waiting. |
| `degraded` | It is `1` | The disk is failing. No message is being accepted. |
| `disk_low` | It is `1` | The disk is almost full. No message is being accepted. |
| `dead_lettered` | It goes up | There are new messages in `failed/`. Somebody has to [look at them](backend.md#look-at-the-failed-messages). |

## Something is wrong

### Messages do not reach my backend

1. **Is `SINK_URL` set?** Without it, messages are thrown away. The log warns about it at startup.
2. **Has it been 10 seconds?** With little traffic it takes that long (`ROTATION_INTERVAL`).
3. **What does the log say?** `sink keeps failing` comes with the answer of your backend.
4. **Are they in `failed/`?** Then your backend refused them. The [reason](backend.md#look-at-the-failed-messages) is in the
   file.
5. **Is the engine in Docker?** `localhost` is the container, [not your machine](deployment.md#docker).

### The sender gets an error

Look at the `reason` field of the answer. In the metrics, `rejected` counts them by reason.

| `reason` | What to do |
| :--- | :--- |
| `bad_signature` | Check `WEBHOOK_SECRET` and the scheme. Check that the secret has no spaces around it, and that both clocks are right. |
| `invalid_json`, `empty_body` | The sender is not sending JSON. In GitHub, choose `application/json`. |
| `too_large` | Raise `MAX_MESSAGE_SIZE`. |
| `unsupported_encoding` | The sender compresses. Turn it off. |
| `rate_limited` | Raise `RATE_LIMIT_PER_MINUTE`. If there is a proxy, [name it](webhooks.md#behind-a-reverse-proxy). |
| `not_found`, `method_not_allowed` | The URL is wrong, or it is not a `POST`. |
| `read_timeout`, `bad_body`, `error` | The request arrives slowly, cut off or malformed. Look at the network or the proxy. |
| `backlog_full` | Your backend is down or slow. See [It is slow](#it-is-slow). |
| `disk_low` | Make room on the disk. On a very small one, lower `MIN_FREE_BYTES`. |
| `failed_full`, `failed_size_unknown` | [Empty `failed/`](backend.md#look-at-the-failed-messages), or check that it can be read. |
| `overloaded`, `ack_timeout`, `ack_not_queued` | The disk is too slow. |
| `unavailable` | The disk is failing. The log says why. It recovers by itself when the disk works again. |
| `body_memory_full` | Many large requests at once. Raise `MAX_BODY_MEMORY`, or put a proxy in front that waits for the whole request, such as nginx. |
| `shutting_down` | It is stopping. Nothing to do. |
| `panic` | A bug in the engine. Please report it with the log. |

### One message holds up the rest

`stalled_lines` is above `0`. Your backend fails with that message, and the rest of its file waits. The other files go on. The log
says which file and line. The engine gives up on it [when it can prove that your backend works](backend.md#when-a-message-never-gets-through).
With little traffic, set `SINK_PROBE_URL`.

### It does not start

| The last line says | What to do |
| :--- | :--- |
| `configuration error` | The next line names the wrong setting. |
| `listen on :8080` | The port is in use. Stop the other program, or change `LISTEN_ADDR`. |
| `admin listen on 127.0.0.1:9090` | The same, with `ADMIN_ADDR`. |
| `data directory is locked by another instance` | Another engine is using that folder. Each one needs its own `DATA_DIR`. |

### The disk is full

What was accepted is still delivered, and that makes room by itself. Nothing is lost. Look at what takes the space: if it is
`failed/`, [empty it](backend.md#look-at-the-failed-messages); if it is `processing/`, your backend is not keeping up.

## It is slow

**Delivery depends on your backend.** The most it can deliver per second is:

```text
WORKERS × SINK_CONCURRENCY ÷ seconds your backend takes to answer
```

By default, with a backend that takes 20 ms: 4 × 8 ÷ 0.02 = 1,600 messages per second. To deliver more, raise
`SINK_CONCURRENCY` first, then `WORKERS`. Check that your backend can take that many requests at once.

**Receiving depends on your disk.** A disk that takes 1 to 2 ms to save gives more than 10,000 messages per second with
many senders at once. See the [benchmarks](benchmarks.md).

**Messages take 10 seconds to go out.** That is `ROTATION_INTERVAL`. Lower it if you need them sooner.

**You have thousands of connections.** Raise the limit of open files: `ulimit -n 65535`. The systemd service already does.

## All the metrics

In `/debug/vars`, besides the four [to alert on](#what-to-alert-on). Those that end in `_sum` and `_count` go in pairs: divide
the first by the second to get the average.

| Metric | What it counts |
| :--- | :--- |
| **Receiving** | |
| `accepted` | Messages saved to disk. |
| `http_ack_ok` | Requests answered with `200`. It can be lower than `accepted`, if a client left before its answer. |
| `rejected` | Requests refused, by [reason](#the-sender-gets-an-error). |
| `connections_open` / `connections_refused` | Connections open now, and refused because of `MAX_CONNECTIONS`. The refused ones are not in `rejected`. |
| `body_reserved_bytes` | Memory used now by the requests that are arriving. |
| `ack_latency_us_sum` / `ack_count` | Time to answer, in microseconds. |
| **Disk** | |
| `fsync_us_sum` / `fsync_count` | Time to save to disk, in microseconds. |
| `batch_messages_sum` / `batch_count` | Messages saved in one go. |
| `disk_free_bytes` | Free space. `-1` = it cannot be measured, and `MIN_FREE_BYTES` does nothing. |
| `files_rotated` | Files closed and ready to be delivered. |
| **Waiting** | |
| `backlog_files` / `backlog_bytes` | Files waiting to be delivered, and their size. |
| `handoff_pending` / `handoff_pending_bytes` | Of those, the ones still being moved to `processing/`. Normally `0`. |
| `backlog_unknown_time_files` | Of those, the ones whose age is not known. `backlog_oldest_seconds` does not count them. |
| **Delivering** | |
| `delivered` | Messages that your backend accepted. Without `SINK_URL`, messages thrown away. |
| `retried` | Attempts that were repeated. |
| `files_postponed` | Times that a file was left for later because your backend was failing. |
| `stalled_lines` | Files that are stuck on a message now. |
| **Failed** | |
| `given_up` | Messages given up on because of `MAX_LINE_ATTEMPTS`. They are also in `dead_lettered`. |
| `given_up_evidence` | The same, by the proof that was used: `delivery` (another message) or `probe` (`SINK_PROBE_URL`). |
| `give_up_without_evidence` | Times that it did not give up because there was no proof. If it goes up, set `SINK_PROBE_URL`. |
| `failed_bytes` | Size of `failed/`. |
| `failed_size_known` / `failed_scan_age_seconds` | Whether that size is up to date, and how long ago it was measured (`-1` = not yet). |
| **Program** | |
| `build` | Version, commit, Go version and system. |
| `memstats` | Memory, as Go reports it. |
