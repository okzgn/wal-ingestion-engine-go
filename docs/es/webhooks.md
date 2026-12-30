# Recibir webhooks

[English](../webhooks.md) · **Español** · [Volver al README](../../README.es.md)

Cómo conectar un emisor y qué recibe como respuesta.

## Qué hay que enviar

Un `POST` a `/webhook` con JSON en el cuerpo, de hasta 1 MiB. Puedes cambiar la [ruta](configuration.md#recepción) y el
[tamaño](configuration.md#recepción).

- Solo se guarda y se entrega el cuerpo. **Las cabeceras no llegan a tu backend**, así que no puede volver a comprobar la
  firma ni leer lo que solo viaja en una cabecera, como `X-GitHub-Event` de GitHub.
- El JSON con saltos de línea y sangría vale. Se guarda en una sola línea.
- Los formularios y los cuerpos comprimidos se rechazan.

## Comprueba quién envía

Sin un secreto, cualquiera que llegue al puerto puede enviarte mensajes. Define dos cosas:

- `WEBHOOK_SECRET`: el secreto que compartes con el emisor.
- `WEBHOOK_SIGNATURE_SCHEME`: cómo firma ese emisor.

A partir de ahí, una petición sin una firma válida recibe un `401`.

### GitHub

```bash
WEBHOOK_SECRET=el-secreto-del-webhook
WEBHOOK_SIGNATURE_SCHEME=github
```

Al crear el webhook en GitHub, elige `application/json` como *Content type*. El predeterminado es un formulario y recibe un
`400`.

### Stripe

```bash
WEBHOOK_SECRET=whsec_...
WEBHOOK_SIGNATURE_SCHEME=stripe
```

### Slack

```bash
WEBHOOK_SECRET=el-signing-secret-de-la-app
WEBHOOK_SIGNATURE_SCHEME=slack
```

Usa la *Events API*. Al registrar la URL, Slack envía una comprobación que el motor responde solo. Los comandos de barra y
las interacciones son formularios, y reciben un `400`.

### Tu propio emisor

Deja el esquema como está (`generic`) y envía el HMAC-SHA256 del cuerpo en la cabecera `X-Signature-256`:

```bash
BODY='{"event": "hello"}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac change-me | sed 's/^.* //')
curl -i localhost:8080/webhook -H "X-Signature-256: sha256=$SIG" -d "$BODY"
```

Así, quien copie una petición puede volver a enviarla. Para evitarlo, firma también la hora. Define
`WEBHOOK_TIMESTAMP_HEADER=X-Timestamp` y firma la hora en segundos, un punto y el cuerpo:

```bash
TS=$(date +%s)
SIG=$(printf '%s.%s' "$TS" "$BODY" | openssl dgst -sha256 -hmac change-me | sed 's/^.* //')
curl -i localhost:8080/webhook -H "X-Timestamp: $TS" -H "X-Signature-256: sha256=$SIG" -d "$BODY"
```

### Qué se firma exactamente

En todos los casos es un HMAC-SHA256 sobre el cuerpo tal como se envió.

| Esquema | Cabecera | Qué se firma | Rechaza peticiones antiguas |
| :--- | :--- | :--- | :--- |
| `generic` | `X-Signature-256: sha256=<hex>` | El cuerpo, o `<ts>.<body>` con `WEBHOOK_TIMESTAMP_HEADER` | Solo con esa cabecera |
| `github` | `X-Hub-Signature-256: sha256=<hex>` | El cuerpo | No: GitHub no envía la hora |
| `stripe` | `Stripe-Signature: t=<ts>,v1=<hex>` | `<t>.<body>`. Si hay varios `v1`, basta con uno válido | Sí |
| `slack` | `X-Slack-Signature: v0=<hex>` y `X-Slack-Request-Timestamp` | `v0:<ts>:<body>` | Sí |

«Antigua» es de más de 5 minutos: cámbialo con `WEBHOOK_TOLERANCE`. Si tu emisor usa otra cabecera, indícala en
`WEBHOOK_SIGNATURE_HEADER`.

### Cambiar el secreto

Solo hay un secreto a la vez. En cuanto lo cambias, lo firmado con el antiguo recibe un `401`. Stripe firma con los dos
durante el cambio. Los demás dependen de sus reintentos, y **GitHub no reintenta**.

## Qué recibe el emisor

| Estado | Qué significa | Qué hacer |
| :---: | :--- | :--- |
| `200` | Guardado en el disco. | Nada. |
| `400` | El cuerpo está vacío, o no es JSON o UTF-8 válido. | Corregir la petición. |
| `401` | Falta la firma o es incorrecta, o la petición es antigua. | Revisar el secreto y el esquema. |
| `404`, `405` | La ruta es incorrecta, o no es un `POST`. | Revisar la URL. |
| `408` | La petición tardó en llegar más de `READ_TIMEOUT`. | Volver a intentarlo. |
| `413` | El cuerpo supera `MAX_MESSAGE_SIZE`. | Enviar menos, o subir el límite. |
| `415` | El cuerpo está comprimido (`Content-Encoding`). | Enviarlo sin comprimir. |
| `429` | Este cliente supera `RATE_LIMIT_PER_MINUTE`. | Bajar el ritmo. |
| `431` | Más de 8 KiB de cabeceras. | Enviar menos. |
| `500` | Un error del motor. Está en el registro. El mensaje puede haberse guardado o no. | Volver a intentarlo y, por favor, avisar. |
| `503` | El motor no puede aceptarlo ahora. | Volver a intentarlo pasado el tiempo de `Retry-After`. |

Salvo el `200`, la respuesta cuenta en JSON qué ha pasado:

```json
{"error": "missing signature", "reason": "bad_signature"}
```

**Volver a intentarlo siempre es seguro.** En el peor de los casos el mensaje se guarda dos veces, y tu backend
[ignora el repetido](backend.md#ignora-los-repetidos).

### Por qué un `503`

Lo dice el campo `reason`:

| `reason` | Qué ocurre | ¿Se guardó? |
| :--- | :--- | :---: |
| `backlog_full` | Hay demasiado esperando a tu backend (`MAX_BACKLOG_BYTES`). | No |
| `disk_low` | El disco está casi lleno (`MIN_FREE_BYTES`). | No |
| `failed_full` | `failed/` supera su límite (`MAX_FAILED_BYTES`). | No |
| `failed_size_unknown` | `failed/` tiene un límite, pero no se pudo medir su tamaño. | No |
| `overloaded` | El disco no da abasto (`QUEUE_SIZE`, `MAX_INFLIGHT_BYTES`). | No |
| `body_memory_full` | Demasiadas peticiones grandes a la vez (`MAX_BODY_MEMORY`). | No |
| `ack_not_queued` | Esperó su turno demasiado tiempo (`ACK_TIMEOUT`). | No |
| `shutting_down` | El motor se está deteniendo. | No |
| `ack_timeout` | El disco tardó demasiado en responder (`ACK_TIMEOUT`). | **Quizá** |
| `unavailable` | El disco está fallando. | **Quizá** |

Con más de `MAX_CONNECTIONS` abiertas, las conexiones nuevas reciben un `503` en texto plano, sin `reason` ni `Retry-After`.

Para saber qué hacer en cada caso, ve a [Algo va mal](operations.md#algo-va-mal).

## Detrás de un proxy inverso

El motor no hace HTTPS: de eso se encarga un proxy inverso, como nginx o Caddy. Si el proxy espera a tener la petición
completa antes de pasarla, como hace nginx de forma predeterminada, también te protege de los clientes que envían muy
despacio.

Si limitas las peticiones de cada cliente con `RATE_LIMIT_PER_MINUTE`, dile al motor de qué proxy fiarse. Si no, todas las
peticiones parecen venir del mismo cliente:

```bash
RATE_LIMIT_PER_MINUTE=600
TRUSTED_PROXIES=10.0.0.5
```

- La dirección del cliente se lee de `X-Forwarded-For`. Si tu proxy usa otra cabecera, indícala en `PROXY_HEADER`.
- La cabecera debe llevar solo direcciones. Si el proxy añade el puerto (`203.0.113.7:51000`), todos sus clientes comparten
  un mismo límite, y el registro avisa de ello.
- Un cliente IPv6 se cuenta por su red `/64`, porque todas las direcciones de esa red son de un mismo cliente.
- No uses `0.0.0.0/0` ni `::/0` salvo que solo el proxy pueda llegar al puerto: con ellos, cualquiera puede elegir la
  dirección con la que se le cuenta.

## Peticiones grandes que se rechazan

Una petición rechazada se responde enseguida, sin esperar al resto del cuerpo, y su conexión se cierra. El motor sigue
leyendo unos segundos lo que el emisor estaba escribiendo, porque la mayoría solo mira la respuesta cuando termina.
