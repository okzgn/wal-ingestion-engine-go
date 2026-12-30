# Deployment

**English** · [Español](es/deployment.md) · [Back to the README](../README.md)

## Before production

- [ ] **Senders sign.** Set `WEBHOOK_SECRET` and the [scheme](webhooks.md#check-who-is-sending).
- [ ] **There is HTTPS.** Put a [reverse proxy](webhooks.md#behind-a-reverse-proxy) in front.
- [ ] **Your backend [ignores repeats](backend.md#ignore-repeats).**
- [ ] **There is enough disk.** At least `MAX_BACKLOG_BYTES` + `MAX_FAILED_BYTES` + `MIN_FREE_BYTES`. It has to be a local disk,
      not a network folder.
- [ ] **`failed/` does not grow without limit.** Set `MAX_FAILED_BYTES`, and decide who looks at those messages.
- [ ] **If there is little traffic, you have set [`SINK_PROBE_URL`](backend.md#if-you-have-little-traffic-set-sink_probe_url).**
- [ ] **You have [alerts](operations.md#what-to-alert-on).**
- [ ] **It has [time to stop](#stopping).**

## Get the program

Choose one:

- **Docker:** `docker pull ghcr.io/okzgn/wal-ingestion-engine-go:3`
- **A binary** for Linux (amd64, arm64) or Windows (amd64), from the
  [releases page](https://github.com/okzgn/wal-ingestion-engine-go/releases). Check it with
  `sha256sum --check --ignore-missing SHA256SUMS`.
- **With Go:** `go install github.com/okzgn/wal-ingestion-engine-go/v3/cmd/ingestor@latest`
- **From the code:** `make build` leaves it in `bin/ingestor`.

`ingestor version` says which one you have. On macOS it works for development, but it is not tested there and there are no
binaries.

## Docker

```bash
docker run -d --name ingestor -p 8080:8080 -v wal-data:/data \
  -e SINK_URL=http://host.docker.internal:9000/events \
  -e WEBHOOK_SECRET=change-me \
  ghcr.io/okzgn/wal-ingestion-engine-go:3
```

- **Do not forget the volume** on `/data`. Without it, the messages are lost with the container.
- `localhost` in `SINK_URL` is the container itself. `host.docker.internal` is your machine. On Linux, also add
  `--add-host=host.docker.internal:host-gateway`.
- Stop it with `docker stop -t 30 ingestor`. In Compose, `stop_grace_period: 30s`. The 10 seconds of Docker are too short.
- Docker already checks its health by itself. If you turn the admin server off (`ADMIN_ADDR=`), it will say that it is
  unhealthy.
- It does not run as root, but as user `65532`. If you mount a folder of yours on `/data`, give it to that user.
- To use a file with the settings: `--env-file .env`.

## Kubernetes

One replica for each volume. Two engines cannot share the data.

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
          env:
            - { name: SINK_URL, value: "http://my-backend/events" }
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

Use `exec` probes, as here. An `httpGet` probe does not work, because the admin server only listens inside the container. If
you need it from outside, set `ADMIN_ADDR=:9090`, and only on a network you trust.

## systemd

The [service file](https://github.com/okzgn/wal-ingestion-engine-go/blob/main/deploy/wal-ingestor.service) comes with the
binary in the Linux downloads. In the repository it is in `deploy/`.

**1. Install.** From the folder of the repository:

```bash
sudo useradd --system --home-dir /var/lib/wal-ingestor --shell /usr/sbin/nologin wal-ingestor
make build && sudo install -m 0755 bin/ingestor /usr/local/bin/wal-ingestor
sudo install -d -m 0755 /etc/wal-ingestor
sudo install -m 0600 .env.example /etc/wal-ingestor/wal-ingestor.env
sudo install -m 0644 deploy/wal-ingestor.service /etc/systemd/system/
sudo systemctl daemon-reload
```

If you downloaded the binary, skip `make build` and use the paths of your files.

**2. Set it up.** Edit `/etc/wal-ingestor/wal-ingestor.env`: at least `SINK_URL` and `WEBHOOK_SECRET`. Without that file the
service does not start.

**3. Start it.**

```bash
sudo systemctl enable --now wal-ingestor
systemctl status wal-ingestor
```

You have to see `ready` in the log. If it restarts over and over, there is a wrong setting: `journalctl -u wal-ingestor` tells
you which.

The messages are in `/var/lib/wal-ingestor`. **Do not set `DATA_DIR` in the file unless you want another folder.** If you do,
use an absolute path, add it to `ReadWritePaths` with `systemctl edit wal-ingestor`, and give it to the `wal-ingestor` user.

## Stopping

The engine stops cleanly with `SIGTERM` or `Ctrl+C`: it stops accepting requests, saves what it has, waits for the deliveries
that are on their way, and exits. What is left is delivered on the next start.

**It can take up to 15 seconds** (`SHUTDOWN_TIMEOUT`), so Docker, Kubernetes or systemd have to wait longer. The examples in
this page wait 30.

If it is killed halfway no message is lost, but some can be delivered again.

It exits with `0` if it stopped cleanly, `1` if something failed or was not ready in time, and `2` if a setting is wrong.
