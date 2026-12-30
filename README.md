# WAL Ingestion Engine

**English** · [Español](README.es.md) · [Website](https://okzgn.github.io/wal-ingestion-engine-go/)

It receives webhooks, saves them to disk, and delivers them to your backend at a pace it can handle.

```text
 sender ── webhook ──► engine ── delivers, retries ──► your backend
        ◄─── 200 ────    │
                     saved to disk
```

When the sender gets its `200`, the message is already on disk. If your backend is slow or down, or the engine
crashes, the message waits there and is delivered later.

It is a single program. There is no database and no message queue to install.

## Try it

You need [Go](https://go.dev/dl/) 1.26.12 or later (from Go 1.21 on, an older one downloads it by itself).

**1. Start the engine.**

```bash
git clone https://github.com/okzgn/wal-ingestion-engine-go.git
cd wal-ingestion-engine-go
go run ./cmd/ingestor
```

Or with Docker, without cloning anything:

```bash
docker run --rm -p 8080:8080 ghcr.io/okzgn/wal-ingestion-engine-go:3
```

**2. Send it a message** from another terminal. The answer is `200 OK`.

```bash
curl -i localhost:8080/webhook -d '{"event": "hello"}'
```

In PowerShell:

```powershell
Invoke-RestMethod -Method Post http://localhost:8080/webhook -Body '{"event": "hello"}'
```

**3. Deliver to your backend.** Until you say where to, messages are saved and then thrown away. Stop the engine with
`Ctrl+C` and start it with the address of your backend:

```bash
go run ./cmd/ingestor -sink-url http://localhost:9000/events
```

Send the message again. Your backend gets a `POST` with the same JSON within about 10 seconds. If you have no backend at
hand, use [this one of ten lines](docs/backend.md#a-backend-to-try-it-with).

## What you can count on

- **A `200` means saved.** The message is valid JSON and is on disk. Any other answer tells the sender what went wrong.
- **What is saved is not lost.** It reaches your backend, or it ends up in the `failed/` folder for you to look at.
- **A backend that is down is not a problem.** The engine keeps trying until it is back.
- **It never accepts what it cannot keep.** With the disk full or too much waiting, it answers `503` so that the sender
  tries again later.

And what you cannot:

- **A message can arrive twice**, for example after a crash. Your backend has to
  [ignore the repeats](docs/backend.md#ignore-repeats).
- **Order is not kept**, unless you [ask for it](docs/backend.md#keep-the-order).
- **There is one copy**, on one disk. Back it up or replicate the disk if you need more.
- **There is no HTTPS.** Put a [reverse proxy](docs/webhooks.md#behind-a-reverse-proxy) in front.

## The settings you will need

| Setting | What it is for |
| :--- | :--- |
| `SINK_URL` | Where to deliver the messages. |
| `SINK_AUTHORIZATION` | The `Authorization` header your backend asks for, such as `Bearer <token>`. |
| `WEBHOOK_SECRET` | The secret you share with the sender. With it, requests without a valid signature are refused. |
| `WEBHOOK_SIGNATURE_SCHEME` | Who signs: `github`, `stripe`, `slack` or `generic`. |
| `DATA_DIR` | Where to save the messages. By default, `./data`. |

They are environment variables. All but the secrets are also flags: `SINK_URL` is `-sink-url`. The rest have defaults that
work: see [all the settings](docs/configuration.md).

## Guides

| I want to… | Guide |
| :--- | :--- |
| Connect GitHub, Stripe, Slack or my own sender | [Receiving webhooks](docs/webhooks.md) |
| Write the backend that gets the messages | [Delivering to your backend](docs/backend.md) |
| Run it with systemd, Docker or Kubernetes | [Deployment](docs/deployment.md) |
| Know if it is well, or what is wrong | [Operations](docs/operations.md) |
| Change a setting | [Configuration](docs/configuration.md) |
| Understand what it does inside | [How it works](docs/how-it-works.md) |
| Move to a newer version | [Upgrading](docs/upgrading.md) |
| Change the code | [Development](docs/development.md) |

Also: [changelog](CHANGELOG.md), [benchmarks](docs/benchmarks.md) and [how to report a security problem](SECURITY.md).

## License

MIT License. Copyright © 2026 [OKZGN](https://okzgn.com)
