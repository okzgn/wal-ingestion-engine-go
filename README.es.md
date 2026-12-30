# WAL Ingestion Engine

[English](README.md) · **Español**

Un motor de ingesta de webhooks escrito en Go y construido en torno a un registro de escritura anticipada
(*write-ahead log*, WAL). Responde `200 OK` **solo después de sincronizar el mensaje con el disco (`fsync`)** y luego
lo entrega a tu backend al ritmo que este admita, con reintentos, puntos de control y recuperación ante caídas.

---

## El problema

Cuando recibes grandes volúmenes de webhooks de terceros:

1. **Tu backend no da abasto.** Reenviar las peticiones directamente a una API o a una base de datos agota los pools de conexiones y te tumba el servicio.
2. **Las colas en memoria pierden datos.** Un reinicio, una caída o una terminación por falta de memoria (OOM) descarta todos los webhooks que ya habías confirmado.
3. **Confirmar tarde provoca avalanchas de reintentos.** Los proveedores agotan su tiempo de espera a los 2-5 segundos y lo envían todo otra vez.

## La solución

- **Confirma rápido y de forma duradera.** `200` significa que el JSON es válido *y* está en disco (`fsync`). Todo lo demás es un `4xx` o un `503` explícito.
- **Desacopla la ingesta de la entrega.** A un lado, una escritura secuencial rápida en disco; al otro, un grupo de workers con reintentos.
- **Sobrevive a las caídas.** Los archivos interrumpidos se reanudan desde un punto de control. Un `kill -9` en plena carga no pierde nada de lo confirmado.
- **Rechaza el exceso de carga con honestidad.** Cuando el disco falla o está casi lleno, o la cola de pendientes está llena, responde `503` + `Retry-After` en lugar de aceptar lo que no puede guardar.

---

## Garantías (y lo que *no* se garantiza)

| | |
|---|---|
| **Durabilidad** | Solo se envía un `200` cuando el `write` + `fsync` del lote ha terminado bien. Un error de disco se comunica a *todos* los mensajes del lote como `503`; nunca se confirma. |
| **Entrega** | **Al menos una vez** (*at-least-once*). Tras una caída pueden volver a entregarse hasta `CHECKPOINT_INTERVAL - 1 + SINK_CONCURRENCY` líneas por cada archivo en curso (más, si un disco lleno impedía guardar los puntos de control). Una parada ordenada solo repite lo que un archivo aplazado había entregado por detrás de su mensaje atascado, y las entregas que sigan sin respuesta al 90 % de `SHUTDOWN_TIMEOUT`. Mientras el proceso vive, una entrega fallida solo se repite a sí misma. |
| **Deduplicación** | Cada entrega lleva `X-Delivery-Id: <archivo>:<línea>`, que identifica un único mensaje almacenado y es idéntico en todos los intentos; de forma predeterminada es también la `Idempotency-Key`. Cubre las reentregas del propio motor, **no** a un emisor que envía dos veces el mismo evento (tras un tiempo de espera agotado o un `503` reintenta, y el reintento es un mensaje nuevo). Para eso, apunta `SINK_KEY_JSON_POINTER` al identificador de evento del emisor: consulta [Deduplicación](#deduplicación). |
| **Orden** | **Ninguno de forma predeterminada.** Los archivos se procesan en paralelo (`WORKERS`) y también los mensajes de un mismo archivo (`SINK_CONCURRENCY`). Con `WORKERS=1` y `SINK_CONCURRENCY=1` los mensajes se entregan en orden de llegada mientras el backend y el disco estén sanos; un archivo aplazado, o uno cuyo traslado a `processing/` haya habido que reintentar, sale más tarde, por detrás de otros más recientes. |
| **Sin pérdidas silenciosas** | Las líneas no válidas, demasiado largas o cortadas nunca se descartan en silencio: van **enteras** a `failed/<archivo>.bad`, y un archivo solo se borra después de haberlo leído hasta el final, con sus mensajes fallidos sincronizados en disco (`fsync`) y con todas sus líneas contabilizadas; si no se puede escribir en `failed/`, el archivo se conserva y se reintenta. Tras una caída, o un reinicio mientras un archivo estaba aplazado, los mensajes fallidos posteriores a su último punto de control pueden aparecer dos veces: deduplica por el número de línea. |
| **Desistir de un mensaje** | Solo con pruebas recientes. Un mensaje que el backend rechaza con un código de estado permanente se aparta de inmediato como fallido. Uno que sigue fallando con un error transitorio se aparta cuando ha atascado su archivo `MAX_LINE_ATTEMPTS` veces seguidas, **después** se entrega un mensaje posterior de ese archivo (o `SINK_PROBE_URL` dice que el backend admite tráfico), **y** el mensaje vuelve a fallar tras eso. Los éxitos anteriores y los demás archivos no sirven de prueba, así que un backend caído nunca hace que se aparte nada, por mucho que dure la caída. Consulta [Un mensaje que el backend no puede aceptar](#un-mensaje-que-el-backend-no-puede-aceptar). |
| **No incluido** | Replicación (el disco es el punto único de fallo), TLS (pon un proxy inverso delante), entrega exactamente una vez. La durabilidad es tan buena como el `fsync` de tu disco; comprueba que la caché de escritura no miente. En Windows no existe el `fsync` de directorios: en su lugar, los cambios de nombre se escriben directamente en disco (`MOVEFILE_WRITE_THROUGH`). |

---

## Arquitectura

```text
              Peticiones HTTP de webhooks
                       │
                       ▼
      ┌────────────────────────────────────┐
      │  Servidor Fiber                    │   400 JSON vacío/no válido  401 firma incorrecta
      │  valida · HMAC · compacta en una   │   413 demasiado grande      415 Content-Encoding
      │  sola línea · control de admisión  │   429 límite de peticiones  503 no duradero / lleno
      └────────────────┬───────────────────┘
                       │ Submit() + Receipt.Wait(): ACK duradero
                       ▼
      ┌────────────────────────────────────┐
      │  Escritor del WAL (1 goroutine)    │   escritura agrupada: reúne lo que haya en cola,
      │  un write + un fsync por lote      │   un write(2), un fsync(2), confirma a todos
      │  modo degradado si falla el disco  │   rota por MAX_FILE_SIZE / ROTATION_INTERVAL
      └────────────────┬───────────────────┘
                       │ archivo rotado: rename + fsync del directorio
                       ▼
       ingestions/ ──────────► processing/ ──► despachador (FIFO, sin duplicados, pendientes)
                                                   │
                                                   ▼
      ┌────────────────────────────────────┐
      │  Grupo de workers (WORKERS arch.)  │   por línea: valida → Sink.Deliver con
      │  SINK_CONCURRENCY líneas a la vez  │   reintentos; el punto de control es el prefijo
      │  lector · reintentos · p. control  │   contiguo del archivo que ya está resuelto
      └───────┬───────────────┬────────────┘
              │ ok            │ línea rechazada (no válida / muy larga / 4xx permanente / desistida)
              ▼               ▼
        archivo + ckpt    failed/<archivo>.bad
        borrados          destino caído → el archivo se conserva y se reintenta más tarde
```

### Ciclo de vida de los directorios

| Ruta (dentro de `DATA_DIR`) | Contenido |
| :--- | :--- |
| `ingestions/` | El archivo WAL activo, que se está escribiendo y sincronizando. |
| `processing/*.list` | Archivos rotados que esperan a un worker o que uno está procesando. |
| `processing/*.list.ckpt` | Punto de control: cuántas líneas de ese archivo están resueltas del todo. Dos ranuras con suma de comprobación que se sobrescriben en el sitio; una escritura cortada nunca puede perder el valor anterior. |
| `failed/<archivo>.bad` | Mensajes fallidos (*dead letters*), uno por línea: `<número de línea>⇥<motivo>⇥<contenido>`. |
| `failed/<archivo>.bad.txn` | Diario de los mensajes fallidos que se están añadiendo. Desaparece cuando quedan consolidados; una parada o un reinicio deshace el grupo que no lo estaba, cuyas líneas siguen en el archivo de datos. |
| `failed/<archivo>.list` | Archivos de los que se ha desistido tras `MAX_FILE_ATTEMPTS` atascos de entrega consecutivos (desactivado de forma predeterminada). |
| `processing/<archivo>.list.gc` | Nombre reservado para la limpieza: todas las líneas están resueltas y los datos se están eliminando. |
| `processing/<archivo>.list.quarantine` | Marca duradera de un traslado a `failed/` en curso (`MAX_FILE_ATTEMPTS`); un reinicio lo completa. |
| `spool.lock` | Bloqueo de instancia (`0600`): un segundo proceso sobre el mismo `DATA_DIR` se niega a arrancar. |

Los directorios se crean con permisos `0700` y los archivos con `0600`: contienen lo que trajeran los webhooks.
Windows no tiene esos modos; allí heredan los permisos del directorio padre, así que crea `DATA_DIR` dentro de un
directorio privado.

El motor nunca vacía `failed/`. Archiva o borra un `.bad` solo cuando su `.list` ya no esté en `processing/` (o con el
motor parado): hasta entonces el motor puede seguir añadiéndole líneas.

Al arrancar, el motor se recupera de forma secuencial, antes de aceptar tráfico: elimina los puntos de control
huérfanos, traslada a `processing/` los `ingestions/*.list` que hayan quedado y lo pone todo en cola por orden
cronológico.

---

## Contrato HTTP

`POST /webhook` (la ruta es configurable) con un cuerpo JSON.

| Estado | Significado | El emisor debe |
| :---: | :--- | :--- |
| `200` | JSON válido, **almacenado de forma duradera**. | Darlo por entregado. |
| `400` | Cuerpo vacío, UTF-8 no válido, JSON no válido o petición mal formada. | Corregir la petición; no reintentarla tal cual. |
| `401` | Firma ausente o no válida, o marca de tiempo caducada. | Revisar el secreto y el esquema. |
| `404` / `405` | Ruta o método incorrectos. | Corregir la petición. |
| `408` | Las cabeceras o el cuerpo han tardado en llegar más de `READ_TIMEOUT`. | Reintentar. |
| `413` | Cuerpo mayor que `MAX_MESSAGE_SIZE`, declarado o por fragmentos (*chunked*). | Enviar menos. |
| `415` | Lleva `Content-Encoding` (la compresión se rechaza: eludiría el límite de tamaño e invalidaría las firmas). | Enviarlo sin comprimir. |
| `429` | Límite de peticiones por cliente superado: consulta [Detrás de un proxy inverso](#detrás-de-un-proxy-inverso). | Bajar el ritmo. |
| `431` | Más de 8 KiB de cabeceras. | Enviar menos. |
| `500` | Un error de programación, registrado con su traza de pila; el mensaje puede estar almacenado o no. | Reintentar. |
| `503` + `Retry-After` | Consulta la tabla siguiente; el campo `reason` dice de qué caso se trata. | Reintentar con prudencia. |

Todas las respuestas salvo el `200` llevan un cuerpo JSON, `{"error": "...", "reason": "..."}`, y `rejected`, en
`/debug/vars`, las cuenta por motivo: `empty_body`, `invalid_json`, `bad_body` (cortado o mal delimitado), `error` (mal
formado de cualquier otra manera), `bad_signature`, `not_found`, `method_not_allowed`, `read_timeout`, `too_large`,
`unsupported_encoding`, `rate_limited`, `panic` y los de un `503`:

| `reason` | ¿Almacenado? | Causa |
| :--- | :---: | :--- |
| `backlog_full` | No | Hay más de `MAX_BACKLOG_BYTES` esperando al backend. |
| `failed_full` | No | `failed/` ocupa más de `MAX_FAILED_BYTES`. |
| `disk_low` | No | El sistema de archivos de `DATA_DIR` tiene menos de `MIN_FREE_BYTES` libres. |
| `failed_size_unknown` | No | `MAX_FAILED_BYTES` está definido y no se ha podido medir `failed/` recientemente. |
| `body_memory_full` | No | Los cuerpos de petición en memoria han alcanzado `MAX_BODY_MEMORY`. |
| `overloaded` | No | El disco va retrasado: se ha alcanzado `QUEUE_SIZE` o `MAX_INFLIGHT_BYTES`. |
| `ack_not_queued` | No | `ACK_TIMEOUT` venció antes de que el mensaje entrara en la cola. |
| `shutting_down` | No | El motor se está deteniendo. |
| `ack_timeout` | **Quizá** | `ACK_TIMEOUT` venció mientras el disco trabajaba; el mensaje todavía puede llegar a ser duradero. |
| `unavailable` | **Quizá** | El disco está fallando. Si la escritura ya había empezado, el resultado es indeterminado. |

Reintentar es seguro en todos los casos, porque la entrega es al menos una vez. Por encima de `MAX_CONNECTIONS` la
conexión recibe un `503` en texto plano, sin `reason` ni `Retry-After`, que se cuenta en `connections_refused`.

Se acepta JSON con saltos de línea y sangría: cada mensaje se compacta en una sola línea antes de almacenarlo.

Una petición rechazada se responde en cuanto se conoce su suerte, antes de leer su cuerpo (o incluso antes de que se
envíe, con `Expect: 100-continue`), y su conexión se cierra. Durante unos segundos el motor sigue recibiendo, y
desechando, lo que el emisor estaba escribiendo: la mayoría de los emisores solo lee la respuesta cuando ha terminado de
escribir, y se encontraría una conexión rota en lugar de un `413`.

### Detrás de un proxy inverso

El TLS, los límites por cliente y el almacenamiento temporal de las subidas lentas son tarea de un proxy inverso
delante del motor (nginx almacena los cuerpos de las peticiones de forma predeterminada). En ese caso hay que decirle a
`RATE_LIMIT_PER_MINUTE` dónde está el cliente real:

* Indica el proxy en `TRUSTED_PROXIES`. Sin ello, todas las peticiones cuentan como procedentes del proxy.
* `PROXY_HEADER` debe llevar direcciones sin más. Si el proxy añade el puerto (`203.0.113.7:51000`, como hacen algunos
  balanceadores de carga), todos sus clientes comparten un mismo límite, y un aviso en el registro lo advierte.
* Un cliente IPv6 se cuenta por su red `/64`, porque todas las direcciones de esa red son de un mismo cliente.
* `0.0.0.0/0` y `::/0` se fían de cualquiera que llegue al puerto, que podrá elegir la dirección con la que se le
  cuenta. Solo son correctos si nada más que el proxy puede llegar hasta ahí.

### Verificación de firmas

`WEBHOOK_SECRET` activa la verificación; `WEBHOOK_SIGNATURE_SCHEME` indica cómo firma el emisor. Todos los esquemas son
HMAC-SHA256 sobre el cuerpo **sin modificar**.

| Esquema | Cabecera (predeterminada) | Contenido firmado | Protección contra repetición |
| :--- | :--- | :--- | :--- |
| `generic` (predeterminado) | `X-Signature-256: sha256=<hex>` | el cuerpo, o `<ts>.<body>` con `WEBHOOK_TIMESTAMP_HEADER` | solo con la cabecera de marca de tiempo |
| `github` | `X-Hub-Signature-256: sha256=<hex>` | el cuerpo | ninguna (GitHub no envía marca de tiempo) |
| `stripe` | `Stripe-Signature: t=<ts>,v1=<hex>` | `<t>.<body>`; vale cualquiera de los `v1` si hay varios | `WEBHOOK_TOLERANCE` |
| `slack` | `X-Slack-Signature: v0=<hex>` + `X-Slack-Request-Timestamp` | `v0:<ts>:<body>` | `WEBHOOK_TOLERANCE` |

`WEBHOOK_SIGNATURE_HEADER` sustituye el nombre de la cabecera. Qué esperar de cada emisor:

* **Solo se acepta JSON.** Elige `application/json` como tipo de contenido de un webhook de GitHub (el predeterminado
  es un formulario) y usa la Events API de Slack: los comandos de barra y las interacciones son formularios, y reciben
  un `400`.
* **Slack** registra una URL con una petición `url_verification` firmada. El esquema `slack` la responde con su
  desafío (*challenge*) y no la almacena.
* **Las cabeceras se quedan aquí.** Solo se almacena y se entrega el cuerpo compactado, así que tu backend no puede
  volver a comprobar la firma, ni ver lo que viaja únicamente en una cabecera, como `X-GitHub-Event` de GitHub.
* **Solo hay un secreto a la vez.** En cuanto cambia, lo firmado con el antiguo recibe un `401`. Stripe firma con los
  dos mientras se renueva un secreto; los demás dependen de sus reintentos, y GitHub no reintenta.

---

## Primeros pasos

### Instalación

Cada [versión publicada](https://github.com/okzgn/wal-ingestion-engine-go/releases) incluye archivos comprimidos para
Linux (amd64, arm64) y Windows (amd64) con un `SHA256SUMS`, y una imagen multiarquitectura:

```bash
sha256sum --check --ignore-missing SHA256SUMS            # comprueba el archivo que has descargado
docker pull ghcr.io/okzgn/wal-ingestion-engine-go:3      # o :3.1, :3.1.0
go install github.com/okzgn/wal-ingestion-engine-go/v3/cmd/ingestor@latest
ingestor version                                         # ingestor v3.1.0 (commit ...) go1.26.12 linux/amd64
```

Un binario instalado con `go install` conoce su versión, pero no su commit. macOS sirve para desarrollar, pero la
integración continua (CI) no compila ni prueba el motor en él, y no se publican versiones para ese sistema.

### Desde el código fuente

Requiere **Go 1.26.12 o posterior** (`go.mod` fija el mínimo: las revisiones anteriores de la 1.26 tienen
vulnerabilidades conocidas en la biblioteca estándar; `GOTOOLCHAIN=auto` la descarga).

```bash
git clone https://github.com/okzgn/wal-ingestion-engine-go.git
cd wal-ingestion-engine-go
go run ./cmd/ingestor            # escucha en :8080, datos en ./data
make build                       # bin/ingestor, con la versión grabada
```

```bash
curl -i -X POST http://localhost:8080/webhook \
     -H "Content-Type: application/json" \
     -d '{"event": "payment_received", "amount": 100, "customer_id": "cust_12345"}'
```

Reenviar los mensajes a tu backend y exigir firmas:

```bash
SINK_URL=http://localhost:9000/events WEBHOOK_SECRET=change-me go run ./cmd/ingestor
```

```bash
BODY='{"event":"ping"}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac change-me | sed 's/^.* //')
curl -i -X POST http://localhost:8080/webhook -H "X-Signature-256: sha256=$SIG" -d "$BODY"
```

Estado y métricas (servidor de administración, accesible solo desde localhost de forma predeterminada):

```bash
curl localhost:9090/healthz      # el proceso está vivo
curl localhost:9090/readyz       # 503 si no puede aceptar mensajes: WAL degradado, disco casi lleno, pendientes o failed/ por encima de su límite, deteniéndose
curl localhost:9090/debug/vars   # accepted, rejected{reason}, fsync_*, batch_*, backlog_*, delivered, retried, dead_lettered, degraded, build, ...
```

`build`, en `/debug/vars` (y en la línea `starting` del registro), indica la versión en ejecución, el commit, la
versión de Go y la plataforma, igual que `ingestor version`.

El binario puede comprobar su propio estado sin curl ni shell (útil en imágenes distroless):

```bash
ingestor healthcheck                       # ADMIN_ADDR o 127.0.0.1:9090
ingestor healthcheck -admin-addr 127.0.0.1:9090
ingestor healthcheck -ready                # /readyz en lugar de /healthz
```

La opción de línea de comandos prevalece sobre el entorno. Si se omite el host, prueba IPv4 y luego IPv6 dentro del
mismo margen de 3 segundos; `0.0.0.0` y `::` equivalen a la dirección de bucle local (*loopback*), y cualquier otro host
se usa tal cual. Nunca se siguen redirecciones ni proxies del entorno. Códigos de salida: `0` sano, `1`
inaccesible/distinto de 200/desactivado, `2` uso o dirección incorrectos.

Las series de `/debug/vars`, empezando por aquellas para las que conviene crear alertas:

| Métrica | Significado |
| :--- | :--- |
| `backlog_oldest_seconds` | Antigüedad del mensaje indexado más antiguo que sigue en espera. **La cifra que hay que vigilar**: crece sea cual sea el motivo (backend lento o que falla, un archivo atascado en un mensaje, un traspaso que no se completa). |
| `degraded` | `1` mientras el WAL no puede escribir: todas las peticiones reciben `503`. |
| `disk_low` / `disk_free_bytes` | `1` mientras se rechazan mensajes por falta de espacio en disco, y el espacio que queda (`-1` = no se puede medir, y `MIN_FREE_BYTES` no tiene efecto). |
| `backlog_files` / `backlog_bytes` | Archivos rotados aún sin resolver, y su tamaño: por encima de `MAX_BACKLOG_BYTES` todas las peticiones reciben un `503`. |
| `files_postponed` / `retried` | Suben mientras el backend sigue fallando: archivos aplazados para más tarde, y entregas reintentadas antes de llegar a eso. |
| `stalled_lines` | Archivos atascados ahora mismo en un mensaje. |
| `dead_lettered` | Mensajes escritos en `failed/`. Esperan ahí hasta que los [reenvíes](#reenviar-los-mensajes-fallidos) o los descartes. |
| `delivered` | Mensajes que el backend ha aceptado. Sin `SINK_URL`, mensajes descartados. |
| `rejected` | Peticiones rechazadas, por [motivo](#contrato-http). |
| `connections_open` / `connections_refused` | Conexiones en servicio y conexiones rechazadas por superar `MAX_CONNECTIONS`. Una conexión rechazada nunca llega a ser una petición, así que `rejected` no la cuenta. |
| `given_up` / `given_up_evidence` | Mensajes apartados por `MAX_LINE_ATTEMPTS`, desglosados según la prueba (`delivery` o `probe`). |
| `give_up_without_evidence` | Rondas en las que cabía desistir y que terminaron sin una decisión segura. |
| `failed_bytes` / `failed_size_known` / `failed_scan_age_seconds` | Tamaño de `failed/`, si la última medición sigue vigente y qué antigüedad tiene el último recorrido completo (`-1` antes del primero). |
| `files_rotated` | Archivos que el WAL ha cerrado y traspasado. |
| `handoff_pending` / `handoff_pending_bytes` | Archivos rotados cuyo traslado a `processing/` aún no se ha consolidado. Forman parte de los pendientes. |
| `backlog_unknown_time_files` | Archivos pendientes cuya antigüedad se desconoce, que `backlog_oldest_seconds` no tiene en cuenta. |
| `body_reserved_bytes` | Memoria reservada en este momento para los cuerpos de las peticiones y su compactación. |
| `ack_latency_us_sum` / `ack_count` | Tiempo medio de confirmación, en microsegundos. Los pares `fsync_us_sum` / `fsync_count` y `batch_messages_sum` / `batch_count` dan el tiempo medio de `fsync` y el tamaño medio del lote. |
| `http_ack_ok` | Peticiones a las que se ha decidido responder `200`. `accepted` cuenta los mensajes consolidados en el WAL, que pueden incluir alguno cuyo cliente ya había agotado su tiempo de espera. |

---

## Configuración

Cada ajuste es una variable de entorno y, salvo los secretos, también una opción de línea de comandos (`-workers 2`).
**Precedencia: opción > entorno > valor predeterminado.** Una variable de entorno con la cadena vacía cuenta como
definida (`ADMIN_ADDR=` desactiva el servidor de administración). Los tamaños admiten unidades binarias (`KiB`, `MiB`,
`GiB`) o decimales (`KB`, `MB`, `GB`). `ingestor -h` muestra todos los ajustes. Un valor o una combinación no válidos
impiden el arranque, con el código de salida `2` y un mensaje que nombra el ajuste.

| Variable | Predeterminado | Descripción |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8080` | Dirección en la que se escuchan los webhooks. |
| `DATA_DIR` | `./data` | Raíz de `ingestions/`, `processing/`, `failed/`. |
| `ENDPOINT` | `/webhook` | Ruta del webhook, escrita tal como viaja (con codificación porcentual si hace falta). `*` y `:name` son comodines: `/hooks/*`. |
| `MAX_MESSAGE_SIZE` | `1MiB` | Cuerpo más grande admitido; también es el límite del cuerpo HTTP (`413`). Como máximo `16MiB`: la línea más larga que lee la parte de entrega. |
| `MAX_FILE_SIZE` / `ROTATION_INTERVAL` | `1MiB` / `10s` | Rota el archivo WAL al alcanzar este tamaño (se comprueba después de cada lote, así que un archivo puede excederlo en un lote) o al cabo de este tiempo si no está vacío. |
| `MAX_BATCH_SIZE` / `MAX_BATCH_BYTES` | `256` / `1048577` | Límites superiores de una escritura agrupada. `MAX_BATCH_BYTES` cuenta los bytes en disco, incluido el LF de cada registro; debe ser al menos `MAX_MESSAGE_SIZE + 1` y no puede pasar de 64 MiB. |
| `COMMIT_LINGER` | `0s` | Espera adicional opcional para reunir un lote mayor (`0` = escribir de inmediato). Debe ser menor que `ACK_TIMEOUT`. |
| `QUEUE_SIZE` | `4096` | Capacidad de la cola del escritor, en mensajes (como máximo `1048576`). |
| `MAX_INFLIGHT_BYTES` | `64MiB` | `503` por encima de esta cantidad de datos esperando al disco. |
| `MAX_BODY_MEMORY` | `256MiB` | `503` por encima de esta cantidad de bytes de cuerpos sin procesar más su memoria auxiliar de compactación (`0` = sin límite). Debe cubrir `2*MAX_MESSAGE_SIZE+1`. |
| `MAX_BACKLOG_BYTES` | `1GiB` | `503` por encima de esta cantidad de datos sin procesar en disco (`0` = sin límite). |
| `MAX_FAILED_BYTES` | `0` | `503` mientras `failed/` ocupe más que esto (`0` = sin límite). |
| `MIN_FREE_BYTES` | `64MiB` | `503` mientras el sistema de archivos de `DATA_DIR` tenga menos espacio libre que este, para que siempre quepan los puntos de control y los mensajes fallidos (`0` = sin límite). Redúcelo en un volumen de este tamaño aproximado o menor. |
| `WORKERS` | `4` | Archivos que se procesan a la vez. |
| `SINK_CONCURRENCY` | `8` | Mensajes de un mismo archivo que se entregan a la vez (1-64). El backend puede recibir `WORKERS × SINK_CONCURRENCY` peticiones simultáneas. `WORKERS=1` con `SINK_CONCURRENCY=1` = entrega en orden. |
| `CHECKPOINT_INTERVAL` | `50` | Líneas entre un guardado del punto de control y el siguiente. |
| `SINK_URL` | *(vacío)* | Reenvía aquí cada mensaje con `POST`. Vacío = almacenar y descartar. Se respetan `HTTP_PROXY`, `HTTPS_PROXY` y `NO_PROXY`. |
| `SINK_TIMEOUT` | `10s` | Tiempo límite de una petición de entrega. |
| `SINK_MAX_ATTEMPTS` | `5` | Intentos por mensaje antes de aplazar el archivo. |
| `SINK_BACKOFF_BASE` / `SINK_BACKOFF_MAX` | `200ms` / `30s` | Espera entre reintentos de un mensaje (exponencial, con variación aleatoria). |
| `SINK_AUTHORIZATION` | *(vacío)* | Cabecera `Authorization` que se envía con cada entrega, p. ej. `Bearer <token>`. Solo por el entorno; los valores con caracteres de control HTTP se rechazan al arrancar. |
| `SINK_HEADERS` | *(vacío)* | Cabeceras de entrega adicionales, `Name: value, Name2: value2`; un valor no puede contener comas. Solo por el entorno. `Host`, `Idempotency-Key` y `X-Delivery-Id` están reservadas; `Content-Type` se puede sustituir. |
| `SINK_PERMANENT_STATUSES` | `400,413,415,422` | Códigos de estado del destino que apartan un mensaje como fallido; cualquier otro fallo se reintenta. Vacío = ninguno. |
| `SINK_KEY_JSON_POINTER` | *(vacío)* | JSON Pointer (p. ej. `/id`) al identificador de mensaje del propio emisor: un número, o una cadena de 1 a 200 caracteres ASCII visibles. Pasa a ser la `Idempotency-Key`; sin él, la clave es `<archivo>:<línea>`. |
| `SINK_PROBE_URL` | *(vacío)* | Un `GET` que responde `2xx` solo mientras el backend puede aceptar mensajes: la prueba para desistir de un mensaje cuando no puede serlo ninguno posterior. **Defínelo si tienes poco tráfico**, y lee antes [los detalles](#un-mensaje-que-el-backend-no-puede-aceptar). Mismo esquema, host y puerto que `SINK_URL`, sin credenciales ni fragmento. |
| `FILE_RETRY_BASE` / `FILE_RETRY_MAX` | `1s` / `1m` | Espera antes de reintentar un archivo aplazado. |
| `MAX_LINE_ATTEMPTS` | `10` | Plantearse desistir de un mensaje cuando ha atascado su archivo este número de veces seguidas; además hacen falta [pruebas](#un-mensaje-que-el-backend-no-puede-aceptar) de que el backend funciona (`0` = no desistir nunca). |
| `MAX_FILE_ATTEMPTS` | `0` | Trasladar un archivo entero a `failed/` tras este número de atascos de entrega consecutivos en la misma línea (`0` = nunca). Los fallos operativos usan una espera aparte y nunca consumen este contador. |
| `WEBHOOK_SECRET` | *(vacío)* | Activa la verificación de firmas. Solo por el entorno, para que nunca aparezca en la lista de procesos. |
| `WEBHOOK_SIGNATURE_SCHEME` | `generic` | `generic`, `github`, `stripe` o `slack`: consulta [Verificación de firmas](#verificación-de-firmas). |
| `WEBHOOK_SIGNATURE_HEADER` | *(la del esquema)* | Sustituye la cabecera de la firma (`X-Signature-256` para `generic`). |
| `WEBHOOK_TIMESTAMP_HEADER` | *(vacío)* | `generic`: si se define, el MAC cubre `<ts>.<body>` y la marca de tiempo debe ser reciente (protección contra repetición). `slack`: sustituye a `X-Slack-Request-Timestamp`. |
| `WEBHOOK_TOLERANCE` | `5m` | Desfase de reloj admitido para la marca de tiempo. |
| `RATE_LIMIT_PER_MINUTE` | `0` | Límite por cliente (`0` = desactivado). |
| `TRUSTED_PROXIES` | *(vacío)* | Direcciones IP o CIDR de los proxies inversos cuya `PROXY_HEADER` lleva la IP del cliente: consulta [Detrás de un proxy inverso](#detrás-de-un-proxy-inverso). |
| `PROXY_HEADER` | `X-Forwarded-For` | Cabecera que se da por buena si viene de `TRUSTED_PROXIES`; una cadena de proxies se recorre desde la derecha, pasando por alto los que son de confianza. |
| `READ_TIMEOUT` / `WRITE_TIMEOUT` / `IDLE_TIMEOUT` | `10s` / `15s` / `60s` | Tiempos límite de HTTP. Las conexiones persistentes (*keep-alive*) inactivas se cierran, así que no pueden ocupar plazas ni bloquear la parada. |
| `ACK_TIMEOUT` | `5s` | Espera máxima al disco antes de responder `503`. Debe ser menor que `WRITE_TIMEOUT`. |
| `MAX_CONNECTIONS` | `10000` | Máximo de conexiones HTTP simultáneas. Cada una cuesta unos pocos KiB hasta que su cuerpo se admite con cargo a `MAX_BODY_MEMORY`. |
| `SHUTDOWN_TIMEOUT` | `15s` | Plazo de gracia de la parada; toda la secuencia cabe en él. Da al supervisor un tiempo límite de parada mayor. |
| `ADMIN_ADDR` | `127.0.0.1:9090` | Servidor de estado y métricas (`ADMIN_ADDR=` lo desactiva). No tiene autenticación: mantenlo en localhost o en una red de confianza. |
| `ADMIN_PPROF` | `false` | Expone `/debug/pprof` en el servidor de administración, cuya dirección tiene que ser entonces de bucle local. `cmdline` sigue dando `404` y `seconds` está acotado. |
| `LOG_LEVEL` / `LOG_FORMAT` | `info` / `text` | `debug`/`info`/`warn`/`error`; `text` o `json` (estructurado, mediante `log/slog`). |

---

## Integrar tu backend

Los mensajes se entregan a través de la interfaz `Sink` (`internal/sink`):

```go
type Sink interface {
    Deliver(ctx context.Context, key string, line []byte) error
}
```

* Devuelve `nil` si todo ha ido bien.
* Devuelve un error envuelto en `*sink.PermanentError` cuando reintentar no pueda servir de nada: la línea va a `failed/<archivo>.bad` y el procesamiento continúa.
* Devuelve cualquier otro error si el fallo es transitorio: se reintenta con espera creciente; si persiste, el archivo se conserva y se reintenta más tarde. **Nada de lo que va detrás del mensaje fallido se salta ni se borra.**
* `key` es `<archivo>:<línea>`, determinista: úsala para deduplicar.
* `line` es un préstamo de solo lectura hasta que `Deliver` termina. No la retengas ni la modifiques; cópiala si tienes que conservarla. Respeta `ctx` y no dejes trabajo asíncrono que use el búfer.
* A `Deliver` se la llama desde varias goroutines a la vez (`WORKERS × SINK_CONCURRENCY`): debe admitir el uso concurrente.
* La interfaz opcional `sink.Preparer` resuelve los metadatos de cada línea una sola vez, antes del bucle de reintentos; la también opcional `sink.Prober` aporta pruebas de disponibilidad del mismo origen. Un `panic` en estos métodos es un error operativo, nunca un veredicto permanente ni una prueba de entrega.

El paquete es interno, así que un destino propio exige una bifurcación (*fork*) en la que `newSink`, en
`cmd/ingestor/main.go`, devuelva el tipo nuevo. Un backend que hable HTTP no necesita nada de esto.

El destino HTTP incorporado (`SINK_URL`) hace un `POST` con `Content-Type: application/json`, `Idempotency-Key`,
`X-Delivery-Id`, `SINK_AUTHORIZATION` y `SINK_HEADERS`. `2xx` es un éxito; `400`, `413`, `415` y `422` son permanentes
(`SINK_PERMANENT_STATUSES`); todo lo demás es transitorio y se reintenta, a propósito: un `401`/`403` tras una rotación
de credenciales o un `404` durante un despliegue son errores de configuración que hay que corregir, no un motivo para
dar por fallida toda la cola de pendientes. Nunca se siguen las redirecciones (un `301`/`302` convertiría el `POST` en
un `GET` sin cuerpo), así que un `3xx` es un error transitorio hasta que se corrija `SINK_URL`. Un `usuario:contraseña@`
dentro de `SINK_URL` se rechaza: usa `SINK_AUTHORIZATION`. Si el destino recibe un token en la ruta o en la consulta, es
preferible la variable de entorno a la opción de línea de comandos (que aparece en la lista de procesos); los errores de
entrega solo mencionan el esquema y el host, tanto en el registro como en `.bad`.

### Deduplicación

Hay dos cosas distintas que pueden hacer que tu backend vea un mensaje dos veces, y una sola cabecera no puede cubrir
ambas:

| Causa | Qué se repite | Cabecera que no cambia |
| :--- | :--- | :--- |
| El motor reentrega (tras una caída, una parada con un archivo aplazado o una respuesta que se perdió) | El **mismo mensaje almacenado** | `X-Delivery-Id: <archivo>:<línea>` |
| El emisor envía dos veces el mismo evento (agotó su tiempo de espera o recibió un `503`, y reintentó) | **Dos mensajes almacenados** con el mismo contenido | Solo el identificador del propio emisor, dentro del cuerpo |

De forma predeterminada `Idempotency-Key` es igual a `X-Delivery-Id`, lo que cubre solo el primer caso. Si tus emisores
incluyen un identificador en sus eventos, apunta `SINK_KEY_JSON_POINTER` a él (`/id` para Stripe y la mayoría de los
demás, `/event_id` para Slack): su valor pasa a ser la `Idempotency-Key` y los dos casos se reducen a una sola clave. Un
mensaje en el que el puntero no encuentre una cadena o un número conserva la clave del motor.

### Un mensaje que el backend no puede aceptar

Un código de estado permanente (`SINK_PERMANENT_STATUSES`) aparta el mensaje como fallido de inmediato. Un mensaje que
siempre hace que el backend responda `500`, o que agote el tiempo límite, no se distingue de una caída: se reintenta, y
su archivo espera mientras los demás siguen adelante. Cuando ha atascado el archivo `MAX_LINE_ATTEMPTS` veces seguidas
(con los valores predeterminados, unos 5 minutos si el backend responde enseguida y 13 si agota el tiempo límite), el
motor busca pruebas de que el backend funciona, **obtenidas después de un nuevo fallo de ese mensaje**:

1. uno de los `SINK_CONCURRENCY` mensajes siguientes del mismo archivo se entrega ahora; o
2. cuando no puede ser ninguno de ellos, porque ya se entregaron todos, se rechazan o también fallan,
   `SINK_PROBE_URL` responde `2xx`.

Entonces el mensaje se envía una vez más, por si acabara de terminar una caída, y solo si vuelve a fallar va a
`failed/`. Cuando fallan varios mensajes de un archivo, se desiste de ellos de uno en uno. Un backend caído, o que lo
rechaza todo, nunca pierde un mensaje de esta forma.

**Con poco tráfico, define `SINK_PROBE_URL`.** Un mensaje que esté entre los últimos `SINK_CONCURRENCY` de su archivo, y
por tanto cualquiera de un archivo corto, no tiene detrás nada que pueda servir de prueba. Sin una sonda nunca se
desiste de él: sigue pendiente, se reintenta cada `FILE_RETRY_MAX` y se refleja en `stalled_lines` y en
`backlog_oldest_seconds`.

**La sonda debe fallar siempre que fuesen a fallar las entregas**, así que tiene que comprobar lo que estas necesitan:
la base de datos, la cola. Una página de actividad que siempre responda `200` cuesta mensajes válidos durante una caída.
Como precaución, el motor solo se fía de su palabra una vez después de cada entrega real, de modo que una mala sonda
cuesta un mensaje por caída, no toda la cola de pendientes. La petición lleva las mismas credenciales que una entrega.

La cuenta se guarda en memoria y empieza de nuevo con el proceso. `MAX_LINE_ATTEMPTS=0` significa «no desistir nunca».

### Reenviar los mensajes fallidos

```bash
# contenido = tercer campo separado por tabuladores; se detiene en el primer mensaje no aceptado
cut -f3- data/failed/ingest_....list.bad | while IFS= read -r line; do
  printf '%s' "$line" |
    curl -sS --fail -o /dev/null -X POST --data-binary @- localhost:8080/webhook || { echo "no aceptado: $line"; break; }
done
```

Un mensaje reenviado es un mensaje nuevo, con un `X-Delivery-Id` nuevo. Con `WEBHOOK_SECRET` definido, además hay que
firmar cada petición (consulta [Primeros pasos](#primeros-pasos)). Lee antes el motivo, en el segundo campo: lo que se
apartó como `invalid JSON` o `invalid UTF-8` recibe otra vez un `400`, y una línea demasiado larga, un `413`. Una
`unterminated line` es lo que una caída dejó de una escritura que nunca se confirmó: su emisor no recibió ningún `200`, y
se puede descartar.

Un archivo entero del que se haya desistido (`failed/<archivo>.list`, solo con `MAX_FILE_ATTEMPTS`) se devuelve con el
motor parado: muévelo junto con su `.list.ckpt` a `processing/` y arranca. La entrega continúa desde el punto de control.

---

## Despliegue

### Antes de pasar a producción

* **Autentica a los emisores:** `WEBHOOK_SECRET` y el esquema con el que firman. El TLS lo pone el
  [proxy inverso](#detrás-de-un-proxy-inverso).
* **Dimensiona el disco** para `MAX_BACKLOG_BYTES` + `MAX_FAILED_BYTES` + `MIN_FREE_BYTES`, en un sistema de archivos
  local de cuyo `fsync` te puedas fiar. `failed/` no tiene límite de forma predeterminada: define `MAX_FAILED_BYTES` o
  vigila `failed_bytes`.
* **Decide qué pasa con un mensaje que nunca consigue entregarse:**
  [`SINK_PROBE_URL`](#un-mensaje-que-el-backend-no-puede-aceptar) si hay poco tráfico, y quién revisa `failed/`.
* **Haz que el backend [deduplique](#deduplicación).** La entrega es al menos una vez.
* **Crea alertas** para `backlog_oldest_seconds`, `degraded`, `disk_low` y `dead_lettered`.
* **Dale tiempo para detenerse:** el tiempo límite de parada del supervisor debe ser mayor que `SHUTDOWN_TIMEOUT`.

### systemd

`deploy/wal-ingestor.service` (junto al binario en los archivos comprimidos de cada versión) es una unidad reforzada
con `LimitNOFILE=65535`, `KillSignal=SIGTERM` y `TimeoutStopSec=30` (más que `SHUTDOWN_TIMEOUT`). Define
`StateDirectory=wal-ingestor` y `WorkingDirectory=/var/lib/wal-ingestor`, y da a `DATA_DIR` esa ruta absoluta como valor
predeterminado, de modo que el spool nunca se crea por accidente en `/` ni en el directorio de compilación. Los ajustes,
incluido el secreto, están en `/etc/wal-ingestor/wal-ingestor.env` (`chmod 600`), y la unidad no arranca sin ese archivo:
un servicio sin `SINK_URL` aceptaría mensajes para tirarlos. `.env.example` deja `DATA_DIR` comentado: un valor relativo
se resuelve desde el directorio de estado de la unidad, y cualquier otro directorio absoluto necesita una configuración
adicional (*override*) que lo añada a `ReadWritePaths` y dé su propiedad al usuario del servicio.

```bash
sudo useradd --system --home-dir /var/lib/wal-ingestor --shell /usr/sbin/nologin wal-ingestor
make build && sudo install -m 0755 bin/ingestor /usr/local/bin/wal-ingestor   # o el binario de una versión publicada
sudo install -d -m 0755 /etc/wal-ingestor
sudo install -m 0600 .env.example /etc/wal-ingestor/wal-ingestor.env
sudo install -m 0644 deploy/wal-ingestor.service /etc/systemd/system/
sudo systemctl daemon-reload
```

Edita ahora `/etc/wal-ingestor/wal-ingestor.env`: como mínimo, `SINK_URL` y `WEBHOOK_SECRET`. Después inicia el servicio
y compruébalo, porque systemd reinicia una y otra vez el que se detiene por un ajuste incorrecto:

```bash
sudo systemctl enable --now wal-ingestor
systemctl status wal-ingestor                                                 # "ready" en el registro, sin reinicios
```

Si una instalación más antigua todavía exporta `DATA_DIR=./data` desde su archivo de entorno, elimina esa línea o pon la
ruta absoluta antes de actualizar; cuando el spool existente esté en otro sitio, detén el servicio y muévelo
expresamente.

### Docker y Kubernetes

La imagen es distroless, no se ejecuta como root y comprueba su propio estado con el subcomando `healthcheck`. Monta un
volumen en `/data`:

```bash
docker run -p 8080:8080 -v wal-data:/data -e SINK_URL=http://host.docker.internal:9000/events \
  ghcr.io/okzgn/wal-ingestion-engine-go:3
# o constrúyela tú (make docker graba la versión):
docker build --build-arg VERSION=v3.1.0 -t wal-ingestion-engine .
```

`host.docker.internal` es el host en Docker Desktop; en Linux añade `--add-host=host.docker.internal:host-gateway`.
`localhost` en `SINK_URL` sería el propio contenedor. La imagen no tiene shell, y su comprobación de estado necesita el
servidor de administración: con `ADMIN_ADDR=` el contenedor figura como no saludable (*unhealthy*).

En Kubernetes, `/data` necesita un volumen persistente: sin él, un reinicio del contenedor pierde mensajes confirmados.
Ejecuta una sola réplica por volumen (un segundo proceso se rechaza). Las sondas `exec` no requieren publicar el puerto
de administración; `-ready` consulta `/readyz`:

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

Detenla con `docker stop -t 30` (`stop_grace_period: 30s` en Compose, `terminationGracePeriodSeconds: 30` en Kubernetes):
los 10 s que Docker concede de forma predeterminada son menos que `SHUTDOWN_TIMEOUT`. La imagen mantiene el servidor de
administración en `127.0.0.1:9090`, así que el `healthcheck` incorporado (`exec` dentro del contenedor) funciona sin
publicarlo. Una sonda HTTP desde fuera del contenedor exige cambiar `ADMIN_ADDR` expresamente, publicar el puerto y una
red de confianza: el servidor no tiene autenticación, y pprof se rechaza en una dirección que no sea de bucle local.
`/data` se crea con permisos `0700` y pertenece al uid `65532`; un montaje enlazado (*bind mount*) debe traer los suyos.

### Parada ordenada

Con `SIGINT`/`SIGTERM` el motor deja de aceptar conexiones y no inicia ninguna entrega nueva. Las peticiones en curso
terminan y reciben su confirmación (hasta el 60 % de `SHUTDOWN_TIMEOUT`), el WAL se consolida y se cierra (85 %), y las
entregas que ya estaban en camino pueden terminar (90 %); las que queden se abortan, y el siguiente arranque las repite.
Las respuestas que se dan entretanto llevan `Connection: close`, y las conexiones que sigan ocupadas al final de la fase
HTTP se cierran. Los archivos sin terminar se quedan en `processing/` y se reanudan en el siguiente arranque; la última
línea del registro indica cuántos son.

Una parada puede tardar tanto como tu entrega más lenta, así que el tiempo límite de parada del supervisor debe ser
mayor que `SHUTDOWN_TIMEOUT`. El código de salida es `0` tras una parada limpia y `1` si el disco o los workers no
terminaron a tiempo (también si falla el arranque: un puerto ocupado, un directorio de datos en uso). Ni eso ni un
`SIGKILL` pierden nada, solo son menos limpios: el siguiente arranque se reanuda desde lo que haya en disco.

---

## Ajuste del rendimiento

* **El rendimiento lo limita la latencia de `fsync`, no la pila HTTP.** La escritura agrupada amortiza un `fsync` entre todas las peticiones que han llegado entretanto, así que más concurrencia significa lotes mayores, no más lentos. Las rotaciones traspasan el archivo en su propia goroutine, de modo que un cambio de nombre nunca retrasa una escritura.
* **La entrega la limita tu backend, no el motor.** El techo es `WORKERS × SINK_CONCURRENCY ÷ latencia del backend`: 4 × 8 ÷ 20 ms = 1600 mensajes/s con los valores predeterminados. La ingesta es mucho más rápida (más de diez mil por segundo incluso con un `fsync` de 1-2 ms), así que bajo una carga sostenida por encima del techo la cola de pendientes crece hasta que `MAX_BACKLOG_BYTES` la convierte en `503`. Dimensiónalo: sube primero `SINK_CONCURRENCY` (también ayuda cuando hay un solo archivo), después `WORKERS`, y asegúrate de que el backend puede con tantas peticiones a la vez.
* **La latencia de entrega tiene un mínimo.** Un mensaje se entrega después de que rote su archivo: como mucho `ROTATION_INTERVAL` (10 s) más tarde con poca carga, antes si se llena `MAX_FILE_SIZE`. Reduce `ROTATION_INTERVAL` si te importan los segundos; el precio son más archivos y más pequeños.
* **¿El backend lleva mucho tiempo caído?** `MAX_BACKLOG_BYTES` convierte el crecimiento de la cola de pendientes en `503` en lugar de llenar el disco; el emisor reintenta.
* **¿El disco se llena de todos modos?** Otra cosa puede ocupar el espacio que reserva `MIN_FREE_BYTES`. Lo aceptado se sigue entregando y sus archivos se eliminan, lo que libera espacio; solo espera a que lo haya un archivo que tenga algo que escribir en `failed/`. No se pierde nada.
* **Memoria:** los cuerpos de las peticiones están acotados por `MAX_BODY_MEMORY`, los datos que esperan al disco por `MAX_INFLIGHT_BYTES`, y cada archivo en entrega retiene hasta `SINK_CONCURRENCY` mensajes.
* **Emisores que no son de confianza:** un cuerpo reserva el doble de su tamaño de `MAX_BODY_MEMORY` antes de llegar, así que unas 128 subidas lentas de 1 MiB pueden retener el presupuesto predeterminado hasta `READ_TIMEOUT` y convertir otras peticiones en `503 body_memory_full`. Pon delante un proxy inverso que almacene los cuerpos de las peticiones (nginx lo hace de forma predeterminada) o limita ahí las conexiones por cliente.
* **Muchas conexiones:** sube el límite de descriptores de archivo (`ulimit -n 65535`, o `LimitNOFILE` en systemd).
* **Mediciones** (consulta [`docs/benchmarks.md`](docs/benchmarks.md)): en la máquina de desarrollo, la ingesta pasó respecto a v1 de 10 a 1600-2000 peticiones/s con 1 conexión y de 632 a ~35 000 con 64, y a un tercio de eso un día en que su disco iba más lento; la entrega a un backend de 20 ms pasó de 160 a ~1000 mensajes/s con `SINK_CONCURRENCY`.

---

## Actualización

Entre versiones de v3, sustituye el binario o la imagen: los archivos en disco no cambian. Lee antes el apartado
*Changed* del [registro de cambios](CHANGELOG.md), porque una versión puede rechazar al arrancar un ajuste que otra más
antigua ignoraba.

### Actualizar desde v2

v3 toma un directorio de datos de v2.x tal como está: los formatos `.list`, `.ckpt` y `.bad` no han cambiado, y no se
convierte nada. Lo que ha cambiado son los contratos que lo rodean. Comprueba lo siguiente antes de actualizar:

1. **Ajustes con los que ya no arranca.** v3 termina con el código `2`, nombrando el ajuste, cuando uno es incorrecto o
   se ignoraría. Estos son los que v2 dejaba pasar:
   * `MAX_BATCH_BYTES` por debajo de `MAX_MESSAGE_SIZE + 1` o por encima de 64 MiB. El caso habitual es un
     `MAX_BATCH_BYTES=1MiB` explícito con el cuerpo predeterminado de 1 MiB: elimínalo (el valor predeterminado es
     `1048577`) o súbelo;
   * `MAX_BODY_MEMORY` por debajo de `2*MAX_MESSAGE_SIZE + 1`, `COMMIT_LINGER` que no sea menor que `ACK_TIMEOUT`,
     `QUEUE_SIZE` por encima de `1048576`;
   * `SINK_URL` con espacios alrededor o un puerto imposible; `SINK_AUTHORIZATION`, `SINK_HEADERS` o
     `SINK_KEY_JSON_POINTER` sin `SINK_URL`, con caracteres de control o que definan `Host`;
   * `ENDPOINT` con cualquier cosa que no sea una ruta;
   * `WEBHOOK_SIGNATURE_HEADER` sin `WEBHOOK_SECRET`; esa misma, `WEBHOOK_TIMESTAMP_HEADER` o `PROXY_HEADER` con algo que
     no sea un nombre de cabecera; `TRUSTED_PROXIES` con una zona (`fe80::1%eth0`);
   * `ADMIN_PPROF=true` con un `ADMIN_ADDR` que no sea una dirección de bucle local.
2. **Sondas de estado del contenedor.** La imagen mantiene el servidor de administración en `127.0.0.1:9090`. Una sonda
   HTTP desde fuera del contenedor (`httpGet` de Kubernetes, un balanceador de carga) deja de funcionar: cambia a las
   sondas `exec` `ingestor healthcheck` e `ingestor healthcheck -ready`, o define `ADMIN_ADDR=:9090` expresamente en una
   red de confianza.
3. **Emisores.** `503 ack_timeout` significa ahora *indeterminado*: el mensaje puede haberse almacenado de todos modos.
   `503 ack_not_queued` significa que nunca se almacenó. Reintentar cualquiera de los dos es seguro (la entrega es al
   menos una vez y con clave). Un cuerpo que no sea UTF-8 válido recibe un `400`.
4. **Discos pequeños.** Tener menos de `MIN_FREE_BYTES` (64 MiB) libres supone un `503 disk_low`: redúcelo en un volumen
   de ese tamaño aproximado.
5. **Paneles y alertas.** `accepted` cuenta los mensajes consolidados en el WAL; usa `http_ack_ok` para «respuestas
   `200`». Series nuevas: `handoff_pending_bytes`, `backlog_unknown_time_files`,
   `failed_size_known`, `failed_scan_age_seconds`, `given_up_evidence`, `give_up_without_evidence`,
   `body_reserved_bytes`, `disk_low`, `disk_free_bytes`, `connections_open`, `connections_refused` y `build`.
6. **Desistir de un mensaje.** `MAX_LINE_ATTEMPTS` necesita [pruebas](#un-mensaje-que-el-backend-no-puede-aceptar)
   obtenidas después del fallo: con poco tráfico, define `SINK_PROBE_URL`. `MAX_FILE_ATTEMPTS` solo cuenta los atascos
   consecutivos en la misma línea.
7. **systemd.** La unidad no arranca sin `/etc/wal-ingestor/wal-ingestor.env`.
8. **Usuarios de Go.** La ruta del módulo es `github.com/okzgn/wal-ingestion-engine-go/v3`.

**Procedimiento.** Detén v2 de forma ordenada (`systemctl stop wal-ingestor`, `docker stop -t 30`), sustituye el binario
o la imagen, arranca v3 y comprueba `/readyz` y, en la línea `starting` del registro, la versión desplegada. v3
recupera lo que v2 dejó en `ingestions/` y `processing/`.

**Volver a v2.2.** Detén v3 de forma ordenada y busca nombres que v2.2 no conoce:

```bash
find "$DATA_DIR" -name '*.list.gc' -o -name '*.bad.txn' -o -name '*.list.quarantine'
```

Un `.list.gc` es un archivo ya entregado cuya eliminación no terminó; un `.bad.txn`, una escritura interrumpida de
mensajes fallidos; un `.quarantine`, un archivo a medio trasladar a `failed/`. Si aparece alguno, arranca v3 una vez más:
su recuperación los completa al iniciar, antes de aceptar tráfico. Detenlo de nuevo cuando no quede ninguno y arranca
v2.2. Los mensajes que aceptó v3 son líneas `.list` corrientes, y v2.2 los entrega.

### Migrar desde v1

| v1 | v2 y posteriores |
| :--- | :--- |
| `go run .` (`ingestor.go` en la raíz) | `go run ./cmd/ingestor` |
| Puerto `80`, constantes en el código | `LISTEN_ADDR=:8080` de forma predeterminada; todo es configurable. Usa `LISTEN_ADDR=:80` para el puerto antiguo. |
| `./ingestions`, `./processing`, `./failed` en el directorio de trabajo | Dentro de `DATA_DIR` (`./data`). Usa `DATA_DIR=.` para conservar la disposición antigua. |
| Puntos de control de texto `*.list.done` | Puntos de control binarios `*.list.ckpt`. Un `.done` solo se importa cuando todas las líneas que declara son JSON válido y terminado, dentro del límite de entrega; en caso contrario el archivo se procesa de nuevo desde el principio para que las líneas antiguas no válidas lleguen a `.bad`. |
| Error del backend → se borra el resto del archivo | Error del backend → el archivo se conserva y se reintenta con espera creciente. |
| Cualquier cuerpo se acepta con `200` | JSON no válido, `400`; demasiado grande, `413`. |

---

## Desarrollo

```bash
make test          # pruebas unitarias + de extremo a extremo
make test-short    # omite las pruebas de extremo a extremo
make race          # con el detector de carreras (necesita un compilador de C)
make bench         # microbenchmarks del WAL
make lint          # golangci-lint
make vuln          # govulncheck
make check         # fmt, vet, lint, vuln y test; la CI añade el detector de carreras y las compilaciones por plataforma
```

La CI (`.github/workflows/ci.yml`) se ejecuta con cada push a `main`, con cada pull request y una vez por semana, para
que se detecte una vulnerabilidad publicada después del último push. Ejecuta vet y las pruebas con detector de carreras
en Linux y Windows, golangci-lint y govulncheck para ambos sistemas, y las compilaciones para 386 y arm64; arranca la
unidad de systemd con sus restricciones, construye la imagen y envía un mensaje a través de cada una.

Para publicar una versión, añade un apartado `## vX.Y.Z — YYYY-MM-DD` a `CHANGELOG.md` y espera a que la CI pase en ese
mismo commit de `main` antes de subir la etiqueta. `.github/workflows/release.yml` repite la CI sobre el commit
etiquetado y publica los archivos comprimidos, `SHA256SUMS` y la imagen; las etiquetas `latest`, `3` y `3.1` se mueven al
final, cuando se ha visto funcionar la imagen publicada. La versión mayor de la etiqueta debe coincidir con la ruta del
módulo (`/v3`), y su apartado del registro de cambios debe llevar fecha. No modifiques nunca las etiquetas publicadas:
los proxies de módulos de Go pueden guardar una etiqueta en caché en cuanto se sube, antes de que se publiquen los
archivos de la versión.

Las pruebas de extremo a extremo (`internal/e2e`) compilan el binario real, lo conectan a un backend simulado y lo matan
con `kill -9` en plena carga; después comprueban que todos los mensajes confirmados llegaron al backend. La caché de
páginas sobrevive a la muerte del proceso, así que una segunda prueba (`TestPowerLoss_AcknowledgedMessagesSurvive`)
reconstruye el disco a partir de lo que se había sincronizado de verdad con `fsync` en un instante elegido y comprueba
lo mismo. `docs/regressions.md` enumera los errores encontrados hasta ahora y las pruebas que hoy los cubren.
`tools/loadgen` (`make loadgen`) es el generador de carga con el que se hicieron las mediciones; con `-sink-addr`
también ejecuta un backend de latencia fija e informa de la velocidad de vaciado de la cola.

Este archivo es la traducción de [`README.md`](README.md): cualquier cambio se hace en los dos a la vez. Los demás
documentos están en inglés.

Avisos de seguridad: consulta [`SECURITY.md`](SECURITY.md).

---

## Licencia

Licencia MIT.

Copyright © 2026 [OKZGN](https://okzgn.com)
