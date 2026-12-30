# Receiving webhooks

**English** · [Español](es/webhooks.md) · [Back to the README](../README.md)

How to connect a sender, and what it gets back.

## What to send

A `POST` to `/webhook` with JSON in the body, of up to 1 MiB. You can change the [path](configuration.md#receiving) and the
[size](configuration.md#receiving).

- Only the body is saved and delivered. **Headers do not reach your backend**, so it cannot check the signature again, nor
  read what travels only in a header, such as GitHub's `X-GitHub-Event`.
- JSON with line breaks and indentation is fine. It is saved on a single line.
- Forms and compressed bodies are refused.

## Check who is sending

Without a secret, anybody who reaches the port can send you messages. Set two things:

- `WEBHOOK_SECRET`: the secret you share with the sender.
- `WEBHOOK_SIGNATURE_SCHEME`: how that sender signs.

From then on, a request without a valid signature gets a `401`.

### GitHub

```bash
WEBHOOK_SECRET=the-secret-of-the-webhook
WEBHOOK_SIGNATURE_SCHEME=github
```

When you create the webhook in GitHub, choose `application/json` as the *Content type*. The default is a form, and gets a
`400`.

### Stripe

```bash
WEBHOOK_SECRET=whsec_...
WEBHOOK_SIGNATURE_SCHEME=stripe
```

### Slack

```bash
WEBHOOK_SECRET=the-signing-secret-of-the-app
WEBHOOK_SIGNATURE_SCHEME=slack
```

Use the *Events API*. When you register the URL, Slack sends a check that the engine answers by itself. Slash commands and
interactions are forms, and get a `400`.

### Your own sender

Leave the scheme as it is (`generic`) and send the HMAC-SHA256 of the body in the `X-Signature-256` header:

```bash
BODY='{"event": "hello"}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac change-me | sed 's/^.* //')
curl -i localhost:8080/webhook -H "X-Signature-256: sha256=$SIG" -d "$BODY"
```

That lets somebody who copies a request send it again. To prevent it, sign the time too. Set
`WEBHOOK_TIMESTAMP_HEADER=X-Timestamp`, and sign the time in seconds, a dot and the body:

```bash
TS=$(date +%s)
SIG=$(printf '%s.%s' "$TS" "$BODY" | openssl dgst -sha256 -hmac change-me | sed 's/^.* //')
curl -i localhost:8080/webhook -H "X-Timestamp: $TS" -H "X-Signature-256: sha256=$SIG" -d "$BODY"
```

### What exactly is signed

All of them are HMAC-SHA256 over the body as it was sent.

| Scheme | Header | What is signed | Refuses old requests |
| :--- | :--- | :--- | :--- |
| `generic` | `X-Signature-256: sha256=<hex>` | The body, or `<ts>.<body>` with `WEBHOOK_TIMESTAMP_HEADER` | Only with that header |
| `github` | `X-Hub-Signature-256: sha256=<hex>` | The body | No: GitHub does not send the time |
| `stripe` | `Stripe-Signature: t=<ts>,v1=<hex>` | `<t>.<body>`. If there are several `v1`, one valid is enough | Yes |
| `slack` | `X-Slack-Signature: v0=<hex>` and `X-Slack-Request-Timestamp` | `v0:<ts>:<body>` | Yes |

"Old" is more than 5 minutes: change it with `WEBHOOK_TOLERANCE`. If your sender uses another header, name it in
`WEBHOOK_SIGNATURE_HEADER`.

### Changing the secret

There is one secret at a time. As soon as you change it, what was signed with the old one gets a `401`. Stripe signs with
both during the change. The others depend on their retries, and **GitHub does not retry**.

## What the sender gets back

| Status | What it means | What to do |
| :---: | :--- | :--- |
| `200` | Saved to disk. | Nothing. |
| `400` | The body is empty, or is not valid JSON or UTF-8. | Fix the request. |
| `401` | The signature is missing or wrong, or the request is old. | Check the secret and the scheme. |
| `404`, `405` | Wrong path, or not a `POST`. | Check the URL. |
| `408` | The request took longer than `READ_TIMEOUT` to arrive. | Try again. |
| `413` | The body is larger than `MAX_MESSAGE_SIZE`. | Send less, or raise the limit. |
| `415` | The body is compressed (`Content-Encoding`). | Send it uncompressed. |
| `429` | This client goes over `RATE_LIMIT_PER_MINUTE`. | Slow down. |
| `431` | More than 8 KiB of headers. | Send fewer. |
| `500` | A bug in the engine. It is in the log. The message may or may not be saved. | Try again, and please report it. |
| `503` | The engine cannot take it now. | Try again after the time in `Retry-After`. |

Except for the `200`, the answer says what happened in JSON:

```json
{"error": "missing signature", "reason": "bad_signature"}
```

**Trying again is always safe.** At worst the message is saved twice, and your backend
[ignores the repeat](backend.md#ignore-repeats).

### Why a `503`

The `reason` field tells you:

| `reason` | What happens | Was it saved? |
| :--- | :--- | :---: |
| `backlog_full` | Too much is waiting for your backend (`MAX_BACKLOG_BYTES`). | No |
| `disk_low` | The disk is almost full (`MIN_FREE_BYTES`). | No |
| `failed_full` | `failed/` is over its limit (`MAX_FAILED_BYTES`). | No |
| `failed_size_unknown` | `failed/` has a limit, but its size could not be measured. | No |
| `overloaded` | The disk cannot keep up (`QUEUE_SIZE`, `MAX_INFLIGHT_BYTES`). | No |
| `body_memory_full` | Too many large requests at once (`MAX_BODY_MEMORY`). | No |
| `ack_not_queued` | It waited too long for its turn (`ACK_TIMEOUT`). | No |
| `shutting_down` | The engine is stopping. | No |
| `ack_timeout` | The disk took too long to answer (`ACK_TIMEOUT`). | **Perhaps** |
| `unavailable` | The disk is failing. | **Perhaps** |

With more than `MAX_CONNECTIONS` open, new connections get a `503` in plain text, without `reason` or `Retry-After`.

To see what to do about each one, go to [Something is wrong](operations.md#something-is-wrong).

## Behind a reverse proxy

The engine does not do HTTPS: that is the job of a reverse proxy, such as nginx or Caddy. If the proxy waits
for the whole request before passing it on, as nginx does by default, it also protects you from clients that send very
slowly.

If you limit the requests of each client with `RATE_LIMIT_PER_MINUTE`, tell the engine which proxy to believe. Otherwise
all the requests seem to come from the same client:

```bash
RATE_LIMIT_PER_MINUTE=600
TRUSTED_PROXIES=10.0.0.5
```

- The address of the client is read from `X-Forwarded-For`. If your proxy uses another header, name it in `PROXY_HEADER`.
- The header must carry addresses alone. If the proxy adds the port (`203.0.113.7:51000`), all its clients share one limit,
  and the log warns about it.
- An IPv6 client is counted by its `/64` network, because a single customer has all the addresses in it.
- Do not use `0.0.0.0/0` or `::/0` unless only the proxy can reach the port: with them, anybody can choose the address
  they are counted by.

## Large requests that are refused

A refused request is answered at once, without waiting for the rest of the body, and its connection is closed. The engine
still reads for a few seconds what the sender was writing, because most senders only look at the answer when they finish.
