# Configuración

[English](../configuration.md) · **Español** · [Volver al README](../../README.es.md)

Todos los ajustes son opcionales. Para entregar mensajes solo necesitas `SINK_URL` y, en producción, también `WEBHOOK_SECRET`.

## Cómo se definen

Como variables de entorno o como opciones de la línea de comandos. Estas dos líneas hacen lo mismo:

```bash
SINK_URL=http://localhost:9000/events ingestor
ingestor -sink-url http://localhost:9000/events
```

- Si usas las dos, manda la opción.
- Los marcados con **(solo entorno)** no tienen opción, porque las opciones se ven en la lista de procesos.
- Tamaños: `64MiB`, `1GiB`, `500KB`. Tiempos: `200ms`, `10s`, `5m`.
- Una variable vacía cuenta como definida. `ADMIN_ADDR=` apaga el servidor de administración.
- Si un ajuste es incorrecto, el motor no arranca y te dice cuál es.
- `ingestor -h` los muestra todos.

Hay un archivo del que partir: [`.env.example`](../../.env.example).

## Recepción

| Ajuste | Predeterminado | Qué hace |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8080` | Dirección y puerto para los webhooks. |
| `ENDPOINT` | `/webhook` | Ruta de los webhooks. `*` y `:name` son comodines, como en `/hooks/*`. |
| `MAX_MESSAGE_SIZE` | `1MiB` | Mensaje más grande. Como máximo, `16MiB`. |
| `WEBHOOK_SECRET` | *(vacío)* | Secreto compartido con el emisor. Con él, se rechazan las peticiones sin una firma válida. **(solo entorno)** |
| `WEBHOOK_SIGNATURE_SCHEME` | `generic` | Cómo firma el emisor: `generic`, `github`, `stripe` o `slack`. Consulta [Comprueba quién envía](webhooks.md#comprueba-quién-envía). |
| `WEBHOOK_SIGNATURE_HEADER` | *(según el esquema)* | Cabecera con la firma, si no es la habitual. |
| `WEBHOOK_TIMESTAMP_HEADER` | *(vacío)* | Cabecera con la hora que también se firma. Con `slack`, sustituye a la habitual. |
| `WEBHOOK_TOLERANCE` | `5m` | Antigüedad máxima de una petición firmada. |
| `RATE_LIMIT_PER_MINUTE` | `0` | Peticiones por minuto de cada cliente. `0` = sin límite. |
| `TRUSTED_PROXIES` | *(vacío)* | IP o redes de tus proxies. Consulta [Detrás de un proxy inverso](webhooks.md#detrás-de-un-proxy-inverso). |
| `PROXY_HEADER` | `X-Forwarded-For` | Cabecera en la que esos proxies ponen la IP del cliente. Si trae varias, cuenta la última que no sea un proxy de confianza. |

## Entrega

| Ajuste | Predeterminado | Qué hace |
| :--- | :--- | :--- |
| `SINK_URL` | *(vacío)* | Dirección de tu backend. Vacío = los mensajes se guardan y luego se tiran. Se respetan `HTTP_PROXY`, `HTTPS_PROXY` y `NO_PROXY`. |
| `SINK_AUTHORIZATION` | *(vacío)* | Cabecera `Authorization`, como `Bearer <token>`. **(solo entorno)** |
| `SINK_HEADERS` | *(vacío)* | Otras cabeceras: `Name: value, Name2: value2`. Un valor no puede llevar comas. No puedes definir `Host`, `Idempotency-Key` ni `X-Delivery-Id`. **(solo entorno)** |
| `SINK_TIMEOUT` | `10s` | Cuánto esperar la respuesta de tu backend. |
| `SINK_KEY_JSON_POINTER` | *(vacío)* | Dónde lleva el evento su identificador, como `/id`. Tiene que ser un número, o un texto de 1 a 200 caracteres ASCII visibles. Consulta [Ignora los repetidos](backend.md#ignora-los-repetidos). |
| `WORKERS` | `4` | Archivos que se entregan a la vez. |
| `SINK_CONCURRENCY` | `8` | Mensajes de cada archivo que se entregan a la vez, de 1 a 64. En total, `WORKERS` × `SINK_CONCURRENCY`. |
| `ROTATION_INTERVAL` | `10s` | Lo máximo que espera un mensaje antes de empezar a entregarse. |
| `MAX_FILE_SIZE` | `1MiB` | Tamaño con el que un archivo se cierra y empieza a entregarse, sin esperar a `ROTATION_INTERVAL`. |

## Cuando falla una entrega

Consulta [Cuando un mensaje nunca consigue entregarse](backend.md#cuando-un-mensaje-nunca-consigue-entregarse).

| Ajuste | Predeterminado | Qué hace |
| :--- | :--- | :--- |
| `SINK_PERMANENT_STATUSES` | `400,413,415,422` | Respuestas que mandan el mensaje a `failed/` de inmediato. Vacío = ninguna. |
| `SINK_PROBE_URL` | *(vacío)* | Dirección que responde `2xx` solo si tu backend puede procesar mensajes. **Defínela si tienes poco tráfico.** |
| `MAX_LINE_ATTEMPTS` | `10` | Veces que un mensaje puede atascar su archivo antes de que el motor se plantee desistir de él. `0` = no desistir nunca. |
| `SINK_MAX_ATTEMPTS` | `5` | Intentos seguidos antes de dejar el archivo para más tarde. |
| `SINK_BACKOFF_BASE` / `SINK_BACKOFF_MAX` | `200ms` / `30s` | Espera mínima y máxima entre esos intentos. |
| `FILE_RETRY_BASE` / `FILE_RETRY_MAX` | `1s` / `1m` | Espera mínima y máxima antes de volver a un archivo que se dejó para más tarde. |
| `MAX_FILE_ATTEMPTS` | `0` | Veces seguidas que un archivo puede pararse en el mismo mensaje antes de que el **archivo entero** vaya a `failed/`. `0` = nunca. Los fallos del disco no cuentan. |

## Disco y límites

Por encima de estos límites el motor responde `503`, y el emisor lo vuelve a intentar más tarde.

| Ajuste | Predeterminado | Qué hace |
| :--- | :--- | :--- |
| `DATA_DIR` | `./data` | Carpeta de los mensajes. Dos motores no pueden compartirla. |
| `MAX_BACKLOG_BYTES` | `1GiB` | Lo máximo que puede haber esperando a tu backend. `0` = sin límite. |
| `MAX_FAILED_BYTES` | `0` | Lo máximo que puede ocupar `failed/`. `0` = sin límite. |
| `MIN_FREE_BYTES` | `64MiB` | Espacio que siempre se deja libre en el disco. Bájalo si el disco es más o menos de ese tamaño. `0` = sin límite. |
| `MAX_CONNECTIONS` | `10000` | Conexiones abiertas a la vez. |
| `MAX_BODY_MEMORY` | `256MiB` | Memoria para las peticiones que están llegando. Cada una ocupa el doble de su tamaño. `0` = sin límite. |

## Administración y registro

| Ajuste | Predeterminado | Qué hace |
| :--- | :--- | :--- |
| `ADMIN_ADDR` | `127.0.0.1:9090` | Estado y métricas. **No tiene contraseña:** no lo expongas a internet. Vacío = apagado. |
| `ADMIN_PPROF` | `false` | Añade `/debug/pprof`, para analizar el programa. Solo si `ADMIN_ADDR` es local. |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` o `error`. |
| `LOG_FORMAT` | `text` | `text` o `json`. |

## Ajuste fino

Rara vez los necesitarás.

| Ajuste | Predeterminado | Qué hace |
| :--- | :--- | :--- |
| `SHUTDOWN_TIMEOUT` | `15s` | Cuánto tiene para detenerse. Lo que lo haya arrancado debe [esperar más](deployment.md#detenerlo). |
| `ACK_TIMEOUT` | `5s` | Lo máximo que espera al disco antes de responder `503`. Menos que `WRITE_TIMEOUT`. |
| `READ_TIMEOUT` | `10s` | Cuánto puede tardar en llegar una petición. |
| `WRITE_TIMEOUT` | `15s` | Cuánto puede tardar el envío de la respuesta. |
| `IDLE_TIMEOUT` | `60s` | Cuánto sigue abierta una conexión que no se usa. |
| `CHECKPOINT_INTERVAL` | `50` | Cuántos mensajes hay entre un guardado del avance y el siguiente. Más alto = más repetidos tras una caída. |
| `MAX_BATCH_SIZE` | `256` | Máximo de mensajes que se guardan de una vez. |
| `MAX_BATCH_BYTES` | `1048577` | Máximo de bytes que se guardan de una vez. Entre `MAX_MESSAGE_SIZE` + 1 y 64 MiB. |
| `COMMIT_LINGER` | `0s` | Espera adicional para guardar más mensajes de una vez. Menos que `ACK_TIMEOUT`. |
| `QUEUE_SIZE` | `4096` | Mensajes que pueden estar esperando al disco. Como máximo, `1048576`. |
| `MAX_INFLIGHT_BYTES` | `64MiB` | Bytes que pueden estar esperando al disco. |
