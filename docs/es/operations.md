# Operación

[English](../operations.md) · **Español** · [Volver al README](../../README.es.md)

Cómo saber si el motor está bien y qué hacer si no lo está.

## ¿Está bien?

El servidor de administración responde en el puerto 9090, solo desde la misma máquina:

```bash
curl localhost:9090/healthz      # ¿está en marcha?
curl localhost:9090/readyz       # ¿puede aceptar mensajes? (503 = no)
curl localhost:9090/debug/vars   # todas las métricas, en JSON
```

Donde no haya `curl`, puede preguntar el propio programa. Termina con `0` si todo está bien, `1` si no, y `2` si lo has
llamado mal:

```bash
ingestor healthcheck
ingestor healthcheck -ready
```

Pregunta a la dirección de `ADMIN_ADDR`. Para otra, usa `-admin-addr 127.0.0.1:9090`. Se rinde a los 3 segundos.

## Para qué crear alertas

| Métrica | Avisa si | Qué significa |
| :--- | :--- | :--- |
| `backlog_oldest_seconds` | Pasa de unos minutos | **La más importante.** Cuánto lleva esperando el mensaje más antiguo. |
| `degraded` | Vale `1` | El disco está fallando. No se acepta ningún mensaje. |
| `disk_low` | Vale `1` | El disco está casi lleno. No se acepta ningún mensaje. |
| `dead_lettered` | Sube | Hay mensajes nuevos en `failed/`. Alguien tiene que [revisarlos](backend.md#revisa-los-mensajes-fallidos). |

## Algo va mal

### Los mensajes no llegan a mi backend

1. **¿Está definido `SINK_URL`?** Sin él, los mensajes se tiran. El registro lo avisa al arrancar.
2. **¿Han pasado 10 segundos?** Con poco tráfico tarda eso (`ROTATION_INTERVAL`).
3. **¿Qué dice el registro?** `sink keeps failing` viene con la respuesta de tu backend.
4. **¿Están en `failed/`?** Entonces tu backend los rechazó. El [motivo](backend.md#revisa-los-mensajes-fallidos) está en el
   archivo.
5. **¿El motor está en Docker?** `localhost` es el contenedor, [no tu máquina](deployment.md#docker).

### El emisor recibe un error

Mira el campo `reason` de la respuesta. En las métricas, `rejected` los cuenta por motivo.

| `reason` | Qué hacer |
| :--- | :--- |
| `bad_signature` | Revisa `WEBHOOK_SECRET` y el esquema. Comprueba que el secreto no tenga espacios alrededor y que los dos relojes estén en hora. |
| `invalid_json`, `empty_body` | El emisor no está enviando JSON. En GitHub, elige `application/json`. |
| `too_large` | Sube `MAX_MESSAGE_SIZE`. |
| `unsupported_encoding` | El emisor comprime. Desactívalo. |
| `rate_limited` | Sube `RATE_LIMIT_PER_MINUTE`. Si hay un proxy, [indícalo](webhooks.md#detrás-de-un-proxy-inverso). |
| `not_found`, `method_not_allowed` | La URL es incorrecta, o no es un `POST`. |
| `read_timeout`, `bad_body`, `error` | La petición llega despacio, cortada o mal formada. Mira la red o el proxy. |
| `backlog_full` | Tu backend está caído o va lento. Consulta [Va lento](#va-lento). |
| `disk_low` | Haz sitio en el disco. En uno muy pequeño, baja `MIN_FREE_BYTES`. |
| `failed_full`, `failed_size_unknown` | [Vacía `failed/`](backend.md#revisa-los-mensajes-fallidos), o comprueba que se pueda leer. |
| `overloaded`, `ack_timeout`, `ack_not_queued` | El disco es demasiado lento. |
| `unavailable` | El disco está fallando. El registro dice por qué. Se recupera solo cuando el disco vuelve a funcionar. |
| `body_memory_full` | Muchas peticiones grandes a la vez. Sube `MAX_BODY_MEMORY`, o pon delante un proxy que espere a tener la petición completa, como nginx. |
| `shutting_down` | Se está deteniendo. No hay que hacer nada. |
| `panic` | Un error del motor. Por favor, avisa e incluye el registro. |

### Un mensaje atasca a los demás

`stalled_lines` está por encima de `0`. Tu backend falla con ese mensaje, y el resto de su archivo espera. Los demás archivos
siguen adelante. El registro dice qué archivo y qué línea. El motor desiste de él
[cuando puede probar que tu backend funciona](backend.md#cuando-un-mensaje-nunca-consigue-entregarse). Con poco tráfico, define
`SINK_PROBE_URL`.

### No arranca

| La última línea dice | Qué hacer |
| :--- | :--- |
| `configuration error` | La línea siguiente nombra el ajuste incorrecto. |
| `listen on :8080` | El puerto está ocupado. Detén el otro programa, o cambia `LISTEN_ADDR`. |
| `admin listen on 127.0.0.1:9090` | Lo mismo, con `ADMIN_ADDR`. |
| `data directory is locked by another instance` | Otro motor está usando esa carpeta. Cada uno necesita su propio `DATA_DIR`. |

### El disco está lleno

Lo aceptado se sigue entregando, y eso hace sitio por sí solo. No se pierde nada. Mira qué ocupa el espacio: si es `failed/`,
[vacíalo](backend.md#revisa-los-mensajes-fallidos); si es `processing/`, tu backend no da abasto.

## Va lento

**La entrega depende de tu backend.** Lo máximo que puede entregar por segundo es:

```text
WORKERS × SINK_CONCURRENCY ÷ segundos que tarda en responder tu backend
```

De forma predeterminada, con un backend que tarda 20 ms: 4 × 8 ÷ 0.02 = 1600 mensajes por segundo. Para entregar más, sube
primero `SINK_CONCURRENCY` y después `WORKERS`. Comprueba que tu backend puede con tantas peticiones a la vez.

**La recepción depende de tu disco.** Un disco que tarda de 1 a 2 ms en guardar da más de 10 000 mensajes por segundo con
muchos emisores a la vez. Consulta las [mediciones](../benchmarks.md) (en inglés).

**Los mensajes tardan 10 segundos en salir.** Es `ROTATION_INTERVAL`. Bájalo si los necesitas antes.

**Tienes miles de conexiones.** Sube el límite de archivos abiertos: `ulimit -n 65535`. El servicio de systemd ya lo hace.

## Todas las métricas

En `/debug/vars`, además de las cuatro [para alertas](#para-qué-crear-alertas). Las que acaban en `_sum` y `_count` van por
parejas: divide la primera entre la segunda para obtener la media.

| Métrica | Qué cuenta |
| :--- | :--- |
| **Recepción** | |
| `accepted` | Mensajes guardados en el disco. |
| `http_ack_ok` | Peticiones respondidas con `200`. Puede ser menor que `accepted`, si un cliente se fue antes de su respuesta. |
| `rejected` | Peticiones rechazadas, por [motivo](#el-emisor-recibe-un-error). |
| `connections_open` / `connections_refused` | Conexiones abiertas ahora, y rechazadas por `MAX_CONNECTIONS`. Las rechazadas no están en `rejected`. |
| `body_reserved_bytes` | Memoria que usan ahora las peticiones que están llegando. |
| `ack_latency_us_sum` / `ack_count` | Tiempo de respuesta, en microsegundos. |
| **Disco** | |
| `fsync_us_sum` / `fsync_count` | Tiempo de guardado en el disco, en microsegundos. |
| `batch_messages_sum` / `batch_count` | Mensajes que se guardan de una vez. |
| `disk_free_bytes` | Espacio libre. `-1` = no se puede medir, y `MIN_FREE_BYTES` no hace nada. |
| `files_rotated` | Archivos cerrados y listos para entregarse. |
| **En espera** | |
| `backlog_files` / `backlog_bytes` | Archivos que esperan a entregarse, y su tamaño. |
| `handoff_pending` / `handoff_pending_bytes` | De esos, los que todavía se están moviendo a `processing/`. Normalmente, `0`. |
| `backlog_unknown_time_files` | De esos, los que no se sabe de cuándo son. `backlog_oldest_seconds` no los cuenta. |
| **Entrega** | |
| `delivered` | Mensajes que tu backend ha aceptado. Sin `SINK_URL`, mensajes tirados. |
| `retried` | Intentos que se han repetido. |
| `files_postponed` | Veces que se dejó un archivo para más tarde porque tu backend fallaba. |
| `stalled_lines` | Archivos que están atascados ahora en un mensaje. |
| **Fallidos** | |
| `given_up` | Mensajes de los que se ha desistido por `MAX_LINE_ATTEMPTS`. También están en `dead_lettered`. |
| `given_up_evidence` | Lo mismo, según la prueba que se usó: `delivery` (otro mensaje) o `probe` (`SINK_PROBE_URL`). |
| `give_up_without_evidence` | Veces que no desistió porque no había prueba. Si sube, define `SINK_PROBE_URL`. |
| `failed_bytes` | Tamaño de `failed/`. |
| `failed_size_known` / `failed_scan_age_seconds` | Si ese tamaño está al día, y hace cuánto se midió (`-1` = todavía no). |
| **Programa** | |
| `build` | Versión, commit, versión de Go y sistema. |
| `memstats` | Memoria, según Go. |
