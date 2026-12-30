# Delivering to your backend

**English** · [Español](es/backend.md) · [Back to the README](../README.md)

What your backend receives, what it should answer, and what happens when it fails.

## What arrives

Set `SINK_URL` and each message arrives as a `POST` with the same JSON that the sender sent:

```text
POST /events
Content-Type: application/json
X-Delivery-Id: ingest_01798642489235553900_000001_2776.list:1
Idempotency-Key: ingest_01798642489235553900_000001_2776.list:1

{"event":"hello"}
```

- If your backend asks for a password or a token, use `SINK_AUTHORIZATION`. For other headers, `SINK_HEADERS`. Do not put
  credentials in the URL: `user:password@` is refused. If the address itself is secret, set it as an environment variable
  and not as a flag, which can be seen in the list of processes.
- A message takes up to 10 seconds to go out when there is little traffic. To make it faster, lower
  [`ROTATION_INTERVAL`](configuration.md#delivering).
- Up to 32 requests can arrive at once (`WORKERS` × `SINK_CONCURRENCY`).

## What to answer

| Your backend answers | What the engine does |
| :--- | :--- |
| `2xx` | Delivered. It moves on. |
| `400`, `413`, `415`, `422` | It takes it that the message is wrong, and puts it in `failed/`. |
| Anything else, or nothing | It tries again until it works. |

A `401`, a `404` or a redirect are tried again too. They usually mean that something is badly configured, and that is no
reason to give up on the messages. Redirects are not followed: put the final address in `SINK_URL`.

To choose which statuses give up on a message, use `SINK_PERMANENT_STATUSES`.

## A backend to try it with

Save this as `backend.py` and run it with `python3 backend.py`. It prints each message it gets:

```python
from http.server import BaseHTTPRequestHandler, HTTPServer

class Backend(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        print(self.headers["Idempotency-Key"], body.decode(), flush=True)
        self.send_response(200)
        self.end_headers()

HTTPServer(("", 9000), Backend).serve_forever()
```

Its address is `http://localhost:9000/events`.

## Ignore repeats

A message can arrive more than once. **Save the `Idempotency-Key` of what you process, and skip what you have already
seen.** For example, with a unique column in your database.

There are two kinds of repeats:

| What happened | What to do |
| :--- | :--- |
| The engine delivers the same message again: after a crash, or because your answer was lost. | Nothing: the key is the same. |
| The sender sends the same event twice: it did not get the `200` in time, and tried again. | Tell the engine where the event has its identifier. |

For the second, use `SINK_KEY_JSON_POINTER`. With `/id` (Stripe and many others) or `/event_id` (Slack), the
`Idempotency-Key` is the identifier of the event, and both kinds of repeats have the same key:

```bash
SINK_KEY_JSON_POINTER=/id
```

If a message does not have that field, or it is not text or a number, the key is the one of the engine. `X-Delivery-Id`
is always the one of the engine.

## Keep the order

By default several messages are delivered at once, and the order is not kept. To deliver them one by one, in the order
they arrived:

```bash
WORKERS=1
SINK_CONCURRENCY=1
```

It is slower. And if your backend fails for a while, the messages that failed can arrive after newer ones.

## When a message never gets through

Say that your backend answers `500` every time it gets a certain message. The engine cannot tell whether the message is
wrong or your backend is down, so it is careful:

1. It tries again, for longer each time. Meanwhile, the messages of other files go on.
2. After about 5 to 13 minutes (`MAX_LINE_ATTEMPTS`), it looks for **proof that your backend works**: that it accepts one
   of the messages that come after.
3. If it does, the engine sends the message one last time. If it fails again, it goes to `failed/`.

So **a backend that is down does not lose messages**, however long it lasts.

### If you have little traffic, set `SINK_PROBE_URL`

With little traffic there may be no later message to serve as proof. The message then stays there, and is tried again
every minute without end. To avoid it, give the engine an address to ask whether your backend works:

```bash
SINK_PROBE_URL=http://localhost:9000/ready
```

**It must answer `2xx` only when your backend can process messages.** Have it check what it needs, such as the database. If
it always answers `200`, you will lose good messages to `failed/` during an outage. To limit the damage, the engine
believes it only once after each message that it does deliver.

It has to be on the same server as `SINK_URL` (same scheme, host and port), and gets the same credentials.

To never give up on a message, use `MAX_LINE_ATTEMPTS=0`.

## Look at the failed messages

They are in `failed/`, inside `DATA_DIR`. Each `.bad` file has one message per line, with three fields separated by tabs:
the line number, the reason and the message.

```bash
cat data/failed/*.bad
```

**The engine never empties `failed/`.** Before you move or delete a `.bad` file, check that the `.list` file of the same
name is no longer in `processing/`, or stop the engine: it could still be writing to it.

The same line can appear twice after a crash. The line number tells you.

### Send them again

Read the reason first. What failed as `invalid JSON` or `invalid UTF-8` will be refused again. An `unterminated line` can be
thrown away: it is half a message that a crash left, and its sender never got a `200`.

This sends all the messages of a file, and stops at the first one that is not accepted:

```bash
cut -f3- data/failed/ingest_....list.bad | while IFS= read -r line; do
  printf '%s' "$line" |
    curl -sS --fail -o /dev/null -X POST --data-binary @- localhost:8080/webhook || { echo "not accepted: $line"; break; }
done
```

With `WEBHOOK_SECRET` you also have to [sign each one](webhooks.md#your-own-sender). Each message sent again is a new one, with
another `X-Delivery-Id`.

If you use `MAX_FILE_ATTEMPTS`, there can also be whole `.list` files in `failed/`. To deliver them, stop the engine, move the
file and its `.list.ckpt` to `processing/`, and start it.

## If your backend does not speak HTTP

You need your own version of the program. Write a type that implements `Sink`
([`internal/sink`](../internal/sink/sink.go)) and return it from `newSink`, in
[`cmd/ingestor/main.go`](../cmd/ingestor/main.go):

```go
type Sink interface {
    Deliver(ctx context.Context, key string, line []byte) error
}
```

- Return `nil` if it was delivered, a `*sink.PermanentError` if the message is wrong, and any other error to try again.
- It is called from several goroutines at once.
- `line` is only yours until you return. Do not change it, and copy it if you need it later.
- Respect `ctx`, and leave nothing running when you return.
- `key` is the same every time a message is delivered: use it to ignore repeats.
- Two optional interfaces: `sink.Preparer` prepares each message once, before the attempts, and `sink.Prober` does the job of
  `SINK_PROBE_URL`. A `panic` in any of them counts as a failure to try again.
