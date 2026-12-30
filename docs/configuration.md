# Configuration

**English** · [Español](es/configuration.md) · [Back to the README](../README.md)

Every setting is optional. To deliver messages you only need `SINK_URL`, and in production also `WEBHOOK_SECRET`.

## How to set them

As environment variables or as flags. These two lines do the same:

```bash
SINK_URL=http://localhost:9000/events ingestor
ingestor -sink-url http://localhost:9000/events
```

- If you use both, the flag wins.
- The ones marked **(env only)** have no flag, because flags can be seen in the list of processes.
- Sizes: `64MiB`, `1GiB`, `500KB`. Times: `200ms`, `10s`, `5m`.
- An empty variable counts as set. `ADMIN_ADDR=` turns the admin server off.
- If a setting is wrong the engine does not start, and tells you which one it is.
- `ingestor -h` lists them all.

There is a file to start from: [`.env.example`](../.env.example).

## Receiving

| Setting | Default | What it does |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8080` | Address and port for the webhooks. |
| `ENDPOINT` | `/webhook` | Path of the webhooks. `*` and `:name` are wildcards, as in `/hooks/*`. |
| `MAX_MESSAGE_SIZE` | `1MiB` | Largest message. At most `16MiB`. |
| `WEBHOOK_SECRET` | *(empty)* | Secret shared with the sender. With it, requests without a valid signature are refused. **(env only)** |
| `WEBHOOK_SIGNATURE_SCHEME` | `generic` | How the sender signs: `generic`, `github`, `stripe` or `slack`. See [Check who is sending](webhooks.md#check-who-is-sending). |
| `WEBHOOK_SIGNATURE_HEADER` | *(by scheme)* | Header with the signature, if it is not the usual one. |
| `WEBHOOK_TIMESTAMP_HEADER` | *(empty)* | Header with the time that is signed too. With `slack`, it replaces the usual one. |
| `WEBHOOK_TOLERANCE` | `5m` | How old a signed request can be. |
| `RATE_LIMIT_PER_MINUTE` | `0` | Requests per minute for each client. `0` = no limit. |
| `TRUSTED_PROXIES` | *(empty)* | IPs or networks of your proxies. See [Behind a reverse proxy](webhooks.md#behind-a-reverse-proxy). |
| `PROXY_HEADER` | `X-Forwarded-For` | Header where those proxies put the IP of the client. If it has several, the last one that is not a trusted proxy counts. |

## Delivering

| Setting | Default | What it does |
| :--- | :--- | :--- |
| `SINK_URL` | *(empty)* | Address of your backend. Empty = messages are saved and then thrown away. `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` are respected. |
| `SINK_AUTHORIZATION` | *(empty)* | `Authorization` header, such as `Bearer <token>`. **(env only)** |
| `SINK_HEADERS` | *(empty)* | Other headers: `Name: value, Name2: value2`. A value cannot have commas. You cannot set `Host`, `Idempotency-Key` or `X-Delivery-Id`. **(env only)** |
| `SINK_TIMEOUT` | `10s` | How long to wait for an answer from your backend. |
| `SINK_KEY_JSON_POINTER` | *(empty)* | Where the event has its identifier, such as `/id`. It has to be a number, or a text of 1 to 200 visible ASCII characters. See [Ignore repeats](backend.md#ignore-repeats). |
| `WORKERS` | `4` | Files that are delivered at once. |
| `SINK_CONCURRENCY` | `8` | Messages of each file that are delivered at once, from 1 to 64. In total, `WORKERS` × `SINK_CONCURRENCY`. |
| `ROTATION_INTERVAL` | `10s` | The longest a message waits before it starts to be delivered. |
| `MAX_FILE_SIZE` | `1MiB` | Size at which a file is closed and starts to be delivered, without waiting for `ROTATION_INTERVAL`. |

## When a delivery fails

See [When a message never gets through](backend.md#when-a-message-never-gets-through).

| Setting | Default | What it does |
| :--- | :--- | :--- |
| `SINK_PERMANENT_STATUSES` | `400,413,415,422` | Answers that send the message to `failed/` at once. Empty = none. |
| `SINK_PROBE_URL` | *(empty)* | Address that answers `2xx` only if your backend can process messages. **Set it if you have little traffic.** |
| `MAX_LINE_ATTEMPTS` | `10` | Times that a message can hold up its file before the engine thinks of giving up on it. `0` = never give up. |
| `SINK_MAX_ATTEMPTS` | `5` | Attempts in a row before the file is left for later. |
| `SINK_BACKOFF_BASE` / `SINK_BACKOFF_MAX` | `200ms` / `30s` | Shortest and longest wait between those attempts. |
| `FILE_RETRY_BASE` / `FILE_RETRY_MAX` | `1s` / `1m` | Shortest and longest wait before going back to a file that was left for later. |
| `MAX_FILE_ATTEMPTS` | `0` | Times in a row that a file can stop at the same message before the **whole file** goes to `failed/`. `0` = never. Failures of the disk do not count. |

## Disk and limits

Above these limits the engine answers `503`, and the sender tries again later.

| Setting | Default | What it does |
| :--- | :--- | :--- |
| `DATA_DIR` | `./data` | Folder for the messages. Two engines cannot share it. |
| `MAX_BACKLOG_BYTES` | `1GiB` | Most that can be waiting for your backend. `0` = no limit. |
| `MAX_FAILED_BYTES` | `0` | Most that `failed/` can take. `0` = no limit. |
| `MIN_FREE_BYTES` | `64MiB` | Space always left free on the disk. Lower it if the disk is about this size. `0` = no limit. |
| `MAX_CONNECTIONS` | `10000` | Connections open at once. |
| `MAX_BODY_MEMORY` | `256MiB` | Memory for the requests that are arriving. Each one takes twice its size. `0` = no limit. |

## Admin and logs

| Setting | Default | What it does |
| :--- | :--- | :--- |
| `ADMIN_ADDR` | `127.0.0.1:9090` | Health and metrics. **It has no password:** do not expose it to the internet. Empty = off. |
| `ADMIN_PPROF` | `false` | Adds `/debug/pprof`, to analyse the program. Only if `ADMIN_ADDR` is local. |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error`. |
| `LOG_FORMAT` | `text` | `text` or `json`. |

## Fine tuning

You will rarely need these.

| Setting | Default | What it does |
| :--- | :--- | :--- |
| `SHUTDOWN_TIMEOUT` | `15s` | How long it has to stop. Whatever starts it must [wait longer](deployment.md#stopping). |
| `ACK_TIMEOUT` | `5s` | Longest wait for the disk before answering `503`. Less than `WRITE_TIMEOUT`. |
| `READ_TIMEOUT` | `10s` | How long a request can take to arrive. |
| `WRITE_TIMEOUT` | `15s` | How long sending the answer can take. |
| `IDLE_TIMEOUT` | `60s` | How long an unused connection stays open. |
| `CHECKPOINT_INTERVAL` | `50` | How many messages between one save of the progress and the next. Higher = more repeats after a crash. |
| `MAX_BATCH_SIZE` | `256` | Most messages saved in one go. |
| `MAX_BATCH_BYTES` | `1048577` | Most bytes saved in one go. From `MAX_MESSAGE_SIZE` + 1 to 64 MiB. |
| `COMMIT_LINGER` | `0s` | Extra wait to save more messages in one go. Less than `ACK_TIMEOUT`. |
| `QUEUE_SIZE` | `4096` | Messages that can be waiting for the disk. At most `1048576`. |
| `MAX_INFLIGHT_BYTES` | `64MiB` | Bytes that can be waiting for the disk. |
