# Despliegue

[English](../deployment.md) · **Español** · [Volver al README](../../README.es.md)

## Antes de pasar a producción

- [ ] **Los emisores firman.** Define `WEBHOOK_SECRET` y el [esquema](webhooks.md#comprueba-quién-envía).
- [ ] **Hay HTTPS.** Pon delante un [proxy inverso](webhooks.md#detrás-de-un-proxy-inverso).
- [ ] **Tu backend [ignora los repetidos](backend.md#ignora-los-repetidos).**
- [ ] **Hay disco suficiente.** Como mínimo, `MAX_BACKLOG_BYTES` + `MAX_FAILED_BYTES` + `MIN_FREE_BYTES`. Tiene que ser un disco
      local, no una carpeta de red.
- [ ] **`failed/` no crece sin límite.** Define `MAX_FAILED_BYTES` y decide quién revisa esos mensajes.
- [ ] **Si hay poco tráfico, has definido [`SINK_PROBE_URL`](backend.md#si-tienes-poco-tráfico-define-sink_probe_url).**
- [ ] **Tienes [alertas](operations.md#para-qué-crear-alertas).**
- [ ] **Tiene [tiempo para detenerse](#detenerlo).**

## Consigue el programa

Elige una:

- **Docker:** `docker pull ghcr.io/okzgn/wal-ingestion-engine-go:3`
- **Un binario** para Linux (amd64, arm64) o Windows (amd64), de la
  [página de versiones](https://github.com/okzgn/wal-ingestion-engine-go/releases). Compruébalo con
  `sha256sum --check --ignore-missing SHA256SUMS`.
- **Con Go:** `go install github.com/okzgn/wal-ingestion-engine-go/v3/cmd/ingestor@latest`
- **Desde el código:** `make build` lo deja en `bin/ingestor`.

`ingestor version` dice cuál tienes. En macOS sirve para desarrollar, pero ahí no se prueba y no hay binarios.

## Docker

```bash
docker run -d --name ingestor -p 8080:8080 -v wal-data:/data \
  -e SINK_URL=http://host.docker.internal:9000/events \
  -e WEBHOOK_SECRET=change-me \
  ghcr.io/okzgn/wal-ingestion-engine-go:3
```

- **No olvides el volumen** en `/data`. Sin él, los mensajes se pierden con el contenedor.
- `localhost` en `SINK_URL` es el propio contenedor. `host.docker.internal` es tu máquina. En Linux, añade además
  `--add-host=host.docker.internal:host-gateway`.
- Detenlo con `docker stop -t 30 ingestor`. En Compose, `stop_grace_period: 30s`. Los 10 segundos de Docker se quedan cortos.
- Docker ya comprueba su estado por sí solo. Si apagas el servidor de administración (`ADMIN_ADDR=`), dirá que no está sano.
- No se ejecuta como root, sino como el usuario `65532`. Si montas una carpeta tuya en `/data`, dásela a ese usuario.
- Para usar un archivo con los ajustes: `--env-file .env`.

## Kubernetes

Una réplica por volumen. Dos motores no pueden compartir los datos.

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

Usa sondas `exec`, como aquí. Una sonda `httpGet` no funciona, porque el servidor de administración solo escucha dentro del
contenedor. Si lo necesitas desde fuera, define `ADMIN_ADDR=:9090`, y solo en una red de confianza.

## systemd

El [archivo del servicio](https://github.com/okzgn/wal-ingestion-engine-go/blob/main/deploy/wal-ingestor.service) viene junto
al binario en las descargas para Linux. En el repositorio está en `deploy/`.

**1. Instálalo.** Desde la carpeta del repositorio:

```bash
sudo useradd --system --home-dir /var/lib/wal-ingestor --shell /usr/sbin/nologin wal-ingestor
make build && sudo install -m 0755 bin/ingestor /usr/local/bin/wal-ingestor
sudo install -d -m 0755 /etc/wal-ingestor
sudo install -m 0600 .env.example /etc/wal-ingestor/wal-ingestor.env
sudo install -m 0644 deploy/wal-ingestor.service /etc/systemd/system/
sudo systemctl daemon-reload
```

Si has descargado el binario, sáltate `make build` y usa las rutas de tus archivos.

**2. Configúralo.** Edita `/etc/wal-ingestor/wal-ingestor.env`: como mínimo, `SINK_URL` y `WEBHOOK_SECRET`. Sin ese archivo el
servicio no arranca.

**3. Arráncalo.**

```bash
sudo systemctl enable --now wal-ingestor
systemctl status wal-ingestor
```

Tienes que ver `ready` en el registro. Si se reinicia una y otra vez, hay un ajuste incorrecto: `journalctl -u wal-ingestor`
te dice cuál.

Los mensajes están en `/var/lib/wal-ingestor`. **No definas `DATA_DIR` en el archivo salvo que quieras otra carpeta.** Si lo
haces, usa una ruta absoluta, añádela a `ReadWritePaths` con `systemctl edit wal-ingestor` y dásela al usuario `wal-ingestor`.

## Detenerlo

El motor se detiene de forma ordenada con `SIGTERM` o `Ctrl+C`: deja de aceptar peticiones, guarda lo que tiene, espera a las
entregas que están en camino y termina. Lo que quede se entrega en el siguiente arranque.

**Puede tardar hasta 15 segundos** (`SHUTDOWN_TIMEOUT`), así que Docker, Kubernetes o systemd tienen que esperar más. Los
ejemplos de esta página esperan 30.

Si se le mata a medias no se pierde ningún mensaje, pero algunos pueden entregarse otra vez.

Termina con `0` si se detuvo de forma ordenada, `1` si algo falló o no acabó a tiempo, y `2` si un ajuste es incorrecto.
