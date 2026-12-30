# Actualización

[English](../upgrading.md) · **Español** · [Volver al README](../../README.es.md)

## Entre versiones 3

1. Lee *Changed* en el [registro de cambios](../../CHANGELOG.md) (en inglés). Una versión nueva puede rechazar un ajuste
   incorrecto que la anterior ignoraba.
2. Detén el motor, sustituye el binario o la imagen, y arráncalo.

Los datos se quedan como están.

## Actualizar desde v2

La versión 3 usa los datos de la versión 2 tal como están. No hay que convertir nada.

**1. Antes de empezar, mira si algo de esto te afecta:**

| Si… | Haz esto |
| :--- | :--- |
| Defines `MAX_BATCH_BYTES=1MiB` | Quítalo. Ahora tiene que ser mayor que `MAX_MESSAGE_SIZE`. |
| Compruebas el estado del contenedor desde fuera (`httpGet`, un balanceador de carga) | Usa `ingestor healthcheck`, o define `ADMIN_ADDR=:9090` en una red de confianza. |
| Tienes un disco de unos 64 MiB | Baja `MIN_FREE_BYTES`. |
| Tienes poco tráfico | Define [`SINK_PROBE_URL`](backend.md#si-tienes-poco-tráfico-define-sink_probe_url). Sin él, nunca se desiste de un mensaje que siempre falla. |
| Tienes una gráfica de `accepted` | Para contar las respuestas `200`, usa `http_ack_ok`. |
| Usas systemd | Tiene que existir `/etc/wal-ingestor/wal-ingestor.env`. Si contiene `DATA_DIR=./data`, quita esa línea. Si tus mensajes están en otra carpeta, muévelos con el servicio detenido. |
| Importas el módulo de Go | Ahora es `github.com/okzgn/wal-ingestion-engine-go/v3`. |

**2. Detén la versión 2** de forma ordenada (`systemctl stop wal-ingestor` o `docker stop -t 30`) y sustituye el binario o la
imagen.

**3. Arranca la versión 3.** La línea `starting` del registro dice qué versión es, y `/readyz` si está lista. Continúa con lo que
estaba pendiente.

### Si no arranca

Termina con `2` y nombra el ajuste. La versión 3 rechaza estos, que la versión 2 dejaba pasar:

- `MAX_BATCH_BYTES` menor que `MAX_MESSAGE_SIZE` + 1, o mayor que 64 MiB.
- `MAX_BODY_MEMORY` menor que el doble de `MAX_MESSAGE_SIZE` + 1.
- `COMMIT_LINGER` que no sea menor que `ACK_TIMEOUT`.
- `QUEUE_SIZE` mayor que `1048576`.
- `SINK_URL` con espacios alrededor o un puerto imposible.
- `SINK_AUTHORIZATION`, `SINK_HEADERS` o `SINK_KEY_JSON_POINTER` sin `SINK_URL`, o con caracteres de control.
- `SINK_HEADERS` que defina `Host`.
- `ENDPOINT` que no sea solo una ruta.
- `WEBHOOK_SIGNATURE_HEADER` sin `WEBHOOK_SECRET`.
- `WEBHOOK_SIGNATURE_HEADER`, `WEBHOOK_TIMESTAMP_HEADER` o `PROXY_HEADER` con algo que no sea el nombre de una cabecera.
- `TRUSTED_PROXIES` con una zona, como `fe80::1%eth0`.
- `ADMIN_PPROF=true` con un `ADMIN_ADDR` que no sea local.

### Qué más cambia

- `503 ack_timeout` significa ahora que el mensaje **quizá** se guardó. Si no se guardó, la respuesta es `503 ack_not_queued`.
- Un cuerpo que no sea UTF-8 válido recibe un `400`.
- `MAX_FILE_ATTEMPTS` solo cuenta las veces seguidas que un archivo se para en el mismo mensaje.
- Hay [métricas nuevas](operations.md#todas-las-métricas).

### Volver a la versión 2.2

1. Detén la versión 3 de forma ordenada.
2. Busca archivos a medias, que la versión 2.2 no entiende:

   ```bash
   find "$DATA_DIR" -name '*.list.gc' -o -name '*.bad.txn' -o -name '*.list.quarantine'
   ```

3. Si hay alguno, arranca la versión 3 y detenla otra vez: los termina ella sola. Repite hasta que no quede ninguno.
4. Arranca la versión 2.2.

## Migrar desde v1

| En v1 | Ahora |
| :--- | :--- |
| `go run .` | `go run ./cmd/ingestor` |
| Puerto `80` | Puerto `8080`. Para el antiguo, `LISTEN_ADDR=:80`. |
| Las carpetas están donde lo arrancas | Están dentro de `./data`. Para dejarlas donde estaban, `DATA_DIR=.` |
| El avance se guarda en `*.list.done` | Se guarda en `*.list.ckpt`. El antiguo se aprovecha si los mensajes que cuenta son válidos. Si no, el archivo se entrega desde el principio. |
| Si el backend falla, se borra el resto del archivo | El archivo se conserva y se vuelve a intentar. |
| Cualquier cosa recibe un `200` | Lo que no es JSON recibe un `400`, y lo que es demasiado grande, un `413`. |
