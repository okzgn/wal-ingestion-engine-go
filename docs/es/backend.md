# Entregar a tu backend

[English](../backend.md) · **Español** · [Volver al README](../../README.es.md)

Qué recibe tu backend, qué debe responder y qué pasa cuando falla.

## Qué llega

Define `SINK_URL` y cada mensaje llega como un `POST` con el mismo JSON que envió el emisor:

```text
POST /events
Content-Type: application/json
X-Delivery-Id: ingest_01798642489235553900_000001_2776.list:1
Idempotency-Key: ingest_01798642489235553900_000001_2776.list:1

{"event":"hello"}
```

- Si tu backend pide una contraseña o un token, usa `SINK_AUTHORIZATION`. Para otras cabeceras, `SINK_HEADERS`. No pongas
  credenciales en la URL: `user:password@` se rechaza. Si la propia dirección es secreta, defínela como variable de entorno y no
  como opción, que se ve en la lista de procesos.
- Con poco tráfico, un mensaje tarda hasta 10 segundos en salir. Para que salga antes, baja
  [`ROTATION_INTERVAL`](configuration.md#entrega).
- Pueden llegar hasta 32 peticiones a la vez (`WORKERS` × `SINK_CONCURRENCY`).

## Qué responder

| Tu backend responde | Qué hace el motor |
| :--- | :--- |
| `2xx` | Entregado. Pasa al siguiente. |
| `400`, `413`, `415`, `422` | Entiende que el mensaje está mal y lo pone en `failed/`. |
| Cualquier otra cosa, o nada | Lo vuelve a intentar hasta que funcione. |

Un `401`, un `404` o una redirección también se reintentan. Suelen indicar que algo está mal configurado, y eso no es motivo
para desistir de los mensajes. Las redirecciones no se siguen: pon la dirección final en `SINK_URL`.

Para elegir con qué estados se desiste de un mensaje, usa `SINK_PERMANENT_STATUSES`.

## Un backend para probar

Guarda esto como `backend.py` y ejecútalo con `python3 backend.py`. Muestra cada mensaje que recibe:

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

Su dirección es `http://localhost:9000/events`.

## Ignora los repetidos

Un mensaje puede llegar más de una vez. **Guarda la `Idempotency-Key` de lo que proceses y sáltate lo que ya hayas visto.**
Por ejemplo, con una columna única en tu base de datos.

Hay dos clases de repetidos:

| Qué ha pasado | Qué hacer |
| :--- | :--- |
| El motor vuelve a entregar el mismo mensaje: tras una caída, o porque se perdió tu respuesta. | Nada: la clave es la misma. |
| El emisor envía dos veces el mismo evento: no recibió el `200` a tiempo y volvió a intentarlo. | Decirle al motor dónde lleva el evento su identificador. |

Para lo segundo, usa `SINK_KEY_JSON_POINTER`. Con `/id` (Stripe y muchos otros) o `/event_id` (Slack), la `Idempotency-Key` es
el identificador del evento, y las dos clases de repetidos llevan la misma clave:

```bash
SINK_KEY_JSON_POINTER=/id
```

Si un mensaje no tiene ese campo, o no es un texto ni un número, la clave es la del motor. `X-Delivery-Id` es siempre la del
motor.

## Mantener el orden

De forma predeterminada se entregan varios mensajes a la vez y no se mantiene el orden. Para entregarlos de uno en uno, en el
orden en que llegaron:

```bash
WORKERS=1
SINK_CONCURRENCY=1
```

Es más lento. Y si tu backend falla durante un rato, los mensajes que fallaron pueden llegar detrás de otros más nuevos.

## Cuando un mensaje nunca consigue entregarse

Supón que tu backend responde `500` cada vez que recibe cierto mensaje. El motor no puede saber si el mensaje está mal o si
tu backend está caído, así que va con cuidado:

1. Lo vuelve a intentar, cada vez más espaciado. Mientras tanto, los mensajes de otros archivos siguen adelante.
2. Al cabo de unos 5 a 13 minutos (`MAX_LINE_ATTEMPTS`), busca una **prueba de que tu backend funciona**: que acepte uno de
   los mensajes que van detrás.
3. Si lo acepta, el motor envía el mensaje una última vez. Si vuelve a fallar, va a `failed/`.

Así, **un backend caído no hace perder mensajes**, por mucho que dure la caída.

### Si tienes poco tráfico, define `SINK_PROBE_URL`

Con poco tráfico puede no haber ningún mensaje posterior que sirva de prueba. Entonces el mensaje se queda ahí y se reintenta
cada minuto sin fin. Para evitarlo, dale al motor una dirección en la que preguntar si tu backend funciona:

```bash
SINK_PROBE_URL=http://localhost:9000/ready
```

**Debe responder `2xx` solo cuando tu backend pueda procesar mensajes.** Haz que compruebe lo que necesita, como la base de
datos. Si siempre responde `200`, durante una caída acabarán en `failed/` mensajes válidos. Para limitar el daño, el motor
solo se fía de ella una vez después de cada mensaje que sí consigue entregar.

Tiene que estar en el mismo servidor que `SINK_URL` (mismo esquema, host y puerto), y recibe las mismas credenciales.

Para no desistir nunca de un mensaje, usa `MAX_LINE_ATTEMPTS=0`.

## Revisa los mensajes fallidos

Están en `failed/`, dentro de `DATA_DIR`. Cada archivo `.bad` tiene un mensaje por línea, con tres campos separados por
tabuladores: el número de línea, el motivo y el mensaje.

```bash
cat data/failed/*.bad
```

**El motor nunca vacía `failed/`.** Antes de mover o borrar un archivo `.bad`, comprueba que el archivo `.list` del mismo
nombre ya no esté en `processing/`, o detén el motor: podría seguir escribiendo en él.

La misma línea puede aparecer dos veces tras una caída. Lo sabrás por el número de línea.

### Volver a enviarlos

Lee antes el motivo. Lo que falló por `invalid JSON` o `invalid UTF-8` se rechazará de nuevo. Una `unterminated line` se puede
tirar: es medio mensaje que dejó una caída, y su emisor nunca recibió un `200`.

Esto envía todos los mensajes de un archivo y se detiene en el primero que no se acepte:

```bash
cut -f3- data/failed/ingest_....list.bad | while IFS= read -r line; do
  printf '%s' "$line" |
    curl -sS --fail -o /dev/null -X POST --data-binary @- localhost:8080/webhook || { echo "no aceptado: $line"; break; }
done
```

Con `WEBHOOK_SECRET` también hay que [firmar cada uno](webhooks.md#tu-propio-emisor). Cada mensaje que vuelves a enviar es uno
nuevo, con otro `X-Delivery-Id`.

Si usas `MAX_FILE_ATTEMPTS`, en `failed/` también puede haber archivos `.list` enteros. Para entregarlos, detén el motor, mueve
el archivo y su `.list.ckpt` a `processing/`, y arráncalo.

## Si tu backend no habla HTTP

Necesitas tu propia versión del programa. Escribe un tipo que implemente `Sink`
([`internal/sink`](../../internal/sink/sink.go)) y devuélvelo desde `newSink`, en
[`cmd/ingestor/main.go`](../../cmd/ingestor/main.go):

```go
type Sink interface {
    Deliver(ctx context.Context, key string, line []byte) error
}
```

- Devuelve `nil` si se entregó, un `*sink.PermanentError` si el mensaje está mal, y cualquier otro error para reintentar.
- Se la llama desde varias goroutines a la vez.
- `line` solo es tuya hasta que terminas. No la cambies, y cópiala si la necesitas después.
- Respeta `ctx` y no dejes nada en marcha al terminar.
- `key` es la misma cada vez que se entrega un mensaje: úsala para ignorar los repetidos.
- Hay dos interfaces opcionales: `sink.Preparer` prepara cada mensaje una sola vez, antes de los intentos, y `sink.Prober`
  hace el trabajo de `SINK_PROBE_URL`. Un `panic` en cualquiera de ellas cuenta como un fallo que se reintenta.
