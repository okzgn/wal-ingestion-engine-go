# Upgrading

**English** · [Español](es/upgrading.md) · [Back to the README](../README.md)

## Between versions 3

1. Read *Changed* in the [changelog](../CHANGELOG.md). A new version can refuse a wrong setting that the previous one ignored.
2. Stop the engine, replace the binary or the image, and start it.

The data stays as it is.

## Upgrading from v2

Version 3 uses the data of version 2 as it is. There is nothing to convert.

**1. Before you start, check whether any of this affects you:**

| If you… | Do this |
| :--- | :--- |
| Set `MAX_BATCH_BYTES=1MiB` | Remove it. It now has to be larger than `MAX_MESSAGE_SIZE`. |
| Check the health of the container from outside (`httpGet`, a load balancer) | Use `ingestor healthcheck`, or set `ADMIN_ADDR=:9090` on a network you trust. |
| Have a disk of about 64 MiB | Lower `MIN_FREE_BYTES`. |
| Have little traffic | Set [`SINK_PROBE_URL`](backend.md#if-you-have-little-traffic-set-sink_probe_url). Without it, a message that always fails is never given up on. |
| Have a chart of `accepted` | To count `200` answers, use `http_ack_ok`. |
| Use systemd | `/etc/wal-ingestor/wal-ingestor.env` has to exist. If it has `DATA_DIR=./data`, remove that line. If your messages are in another folder, move them with the service stopped. |
| Import the Go module | It is now `github.com/okzgn/wal-ingestion-engine-go/v3`. |

**2. Stop version 2** cleanly (`systemctl stop wal-ingestor` or `docker stop -t 30`), and replace the binary or the image.

**3. Start version 3.** The `starting` line of the log says which version it is, and `/readyz` whether it is ready. It goes on
with what was pending.

### If it does not start

It exits with `2` and names the setting. Version 3 refuses these, which version 2 let through:

- `MAX_BATCH_BYTES` smaller than `MAX_MESSAGE_SIZE` + 1, or larger than 64 MiB.
- `MAX_BODY_MEMORY` smaller than twice `MAX_MESSAGE_SIZE` + 1.
- `COMMIT_LINGER` that is not less than `ACK_TIMEOUT`.
- `QUEUE_SIZE` larger than `1048576`.
- `SINK_URL` with spaces around it or an impossible port.
- `SINK_AUTHORIZATION`, `SINK_HEADERS` or `SINK_KEY_JSON_POINTER` without `SINK_URL`, or with control characters.
- `SINK_HEADERS` that sets `Host`.
- `ENDPOINT` that is not just a path.
- `WEBHOOK_SIGNATURE_HEADER` without `WEBHOOK_SECRET`.
- `WEBHOOK_SIGNATURE_HEADER`, `WEBHOOK_TIMESTAMP_HEADER` or `PROXY_HEADER` with something that is not the name of a header.
- `TRUSTED_PROXIES` with a zone, such as `fe80::1%eth0`.
- `ADMIN_PPROF=true` with an `ADMIN_ADDR` that is not local.

### What else changes

- `503 ack_timeout` now means that the message **may** have been saved. If it was not, the answer is `503 ack_not_queued`.
- A body that is not valid UTF-8 gets a `400`.
- `MAX_FILE_ATTEMPTS` only counts the times in a row that a file stops at the same message.
- There are [new metrics](operations.md#all-the-metrics).

### Going back to version 2.2

1. Stop version 3 cleanly.
2. Look for files halfway, which version 2.2 does not understand:

   ```bash
   find "$DATA_DIR" -name '*.list.gc' -o -name '*.bad.txn' -o -name '*.list.quarantine'
   ```

3. If there are any, start version 3 and stop it again: it finishes them by itself. Repeat until there are none.
4. Start version 2.2.

## Migrating from v1

| In v1 | Now |
| :--- | :--- |
| `go run .` | `go run ./cmd/ingestor` |
| Port `80` | Port `8080`. For the old one, `LISTEN_ADDR=:80`. |
| The folders are where you start it | They are inside `./data`. To leave them where they were, `DATA_DIR=.` |
| The progress is saved in `*.list.done` | It is saved in `*.list.ckpt`. The old one is used if the messages it counts are valid. If not, the file is delivered from the start. |
| If the backend fails, the rest of the file is deleted | The file is kept and tried again. |
| Anything gets a `200` | What is not JSON gets a `400`, and what is too large a `413`. |
