# Benchmarks

Measured with `tools/loadgen` (`make loadgen`) against the binary, on the same machine (Windows 11, 12 threads,
local disk, real `fsync`).

```bash
# ingestion only
loadgen -url http://127.0.0.1:<port>/webhook -n <N> -c <C> -size <B>
# ingestion and delivery: loadgen also runs a backend with a fixed latency (point SINK_URL at it)
loadgen -url http://127.0.0.1:<port>/webhook -n <N> -c <C> -size <B> -sink-addr 127.0.0.1:<port+1> -sink-delay 20ms
```

Two different rates matter, and they are bounded by different things:

* **Ingestion** (requests acknowledged per second) is bounded by the `fsync` latency of the disk.
* **Delivery** (messages reaching the backend per second) is bounded by the backend:
  `WORKERS × SINK_CONCURRENCY ÷ backend latency`.

Under sustained load, the lower of the two is the throughput of the system; the difference
accumulates as backlog until `MAX_BACKLOG_BYTES` turns it into `503`s.

## Ingestion

Empty `SINK_URL` (the sink does not influence the ingestion path).

| Concurrency | Size | v1 (`71af138`) | v2.0.0 | v2.2.0 |
|---:|---:|---:|---:|---:|
| 1 | 200 B | 10 req/s (p50 100 ms) | 1,758 req/s (p50 0.52 ms) | **1,600-2,000 req/s** (p50 0.52 ms) |
| 64 | 200 B | 632 req/s (p50 99.9 ms) | 37,705 req/s (p50 1.6 ms) | **~35,000 req/s** (p50 1.6 ms) |
| 64 | 4 KB | 645 req/s (p50 99.4 ms) | 17,897 req/s (p50 3.1 ms) | **~17,000 req/s** (p50 3.0 ms) |
| 256 | 200 B | 41,522 req/s (p50 4.3 ms) | 48,621 req/s (p50 3.8 ms) | not measured (see [Caveats](#caveats)) |

v3.1.0 was compared with v2.2.0 on a day when the `fsync` of the same disk was slower (1.25 ms on average with
one connection), alternating the two builds, three runs each:

| Concurrency | Size | v2.2.0 | v3.1.0 |
|---:|---:|---:|---:|
| 1 | 200 B | 624-634 req/s (p50 1.6 ms) | 617-639 req/s (p50 1.6 ms) |
| 64 | 200 B | 11,900-12,440 req/s (p50 4.8 ms) | 11,792-12,232 req/s (p50 4.9 ms) |

Nothing added since v2.2.0 costs throughput, and the absolute figures are those of the disk: measure on yours.

Why v2 is so much faster than v1: v1 only flushed once 100 messages were queued or a 100 ms ticker
fired, so with little concurrency **every request waited ~100 ms**. v2 does an *adaptive group commit*:
the writer blocks until the first message, gathers without waiting whatever is already queued, writes
the batch with a single `write` and does a single `fsync`. While the `fsync` runs the next messages
pile up, so the batch size adapts to the load by itself. With 256 connections v1 already filled its
batch at once, hence the small gain there.

`make bench` measures the WAL alone.

## Delivery

20,000 messages of 400 B sent over 32 connections, backend answering in 20 ms, `WORKERS=4`, v3.1.0. "Time"
runs from the first request until the backend has received the last message, so it includes the
ingestion (about 2 s) and the wait for the last file to be rotated (`ROTATION_INTERVAL`, 10 s).

| `SINK_CONCURRENCY` | Time until everything is delivered | Drain rate | Duplicates |
|---:|---:|---:|---:|
| 1 (the behaviour up to v2.1) | 2 min 1.7 s | **164 msg/s** | 0 |
| 8 (default) | 19.1 s | **1,049 msg/s** | 0 |
| 32 | 14.0 s | **1,428 msg/s** | 0 |

Reading:

* With 1, a file goes out one message at a time: `WORKERS ÷ latency` = 4 ÷ 0.02 s = 200 msg/s at best.
* With the default of 8 the ceiling is 4 × 8 ÷ 0.02 s = 1,600 msg/s. The measured rate is lower because the run
  is short: the fixed wait for the last rotation weighs on it.
* At 32 the same fixed wait dominates: the backend is no longer the limit for a batch of this size. A longer run
  would get closer to the ceiling.

## Caveats

* The numbers vary ±25 % from one run to the next on this machine, and much more with the state of its disk. The
  order of magnitude and the comparisons hold.
* When comparing two builds, alternate them and repeat: running B always right after A showed an 18 %
  difference at 1 connection that disappeared (and reversed) when the order changed.
* On Windows the `loadgen` *client* gives out before the server does: with 256 connections it exhausts the
  threads of its runtime, and after tens of thousands of connections the ephemeral ports run out, which
  shows as stalls of ~10 s and network errors.
