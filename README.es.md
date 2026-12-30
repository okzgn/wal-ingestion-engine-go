# WAL Ingestion Engine

[English](README.md) · **Español** · [Página web](https://okzgn.github.io/wal-ingestion-engine-go/es/)

Recibe webhooks, los guarda en disco y los entrega a tu backend al ritmo que este pueda atender.

```text
 emisor ── webhook ──► motor ── entrega, reintenta ──► tu backend
        ◄─── 200 ────    │
                  guardado en disco
```

Cuando el emisor recibe su `200`, el mensaje ya está en el disco. Si tu backend va lento o está caído, o si el motor se
cae, el mensaje espera ahí y se entrega más tarde.

Es un solo programa. No hay que instalar ninguna base de datos ni ninguna cola de mensajes.

## Pruébalo

Necesitas [Go](https://go.dev/dl/) 1.26.12 o posterior (desde Go 1.21, una versión anterior la descarga sola).

**1. Arranca el motor.**

```bash
git clone https://github.com/okzgn/wal-ingestion-engine-go.git
cd wal-ingestion-engine-go
go run ./cmd/ingestor
```

O con Docker, sin clonar nada:

```bash
docker run --rm -p 8080:8080 ghcr.io/okzgn/wal-ingestion-engine-go:3
```

**2. Envíale un mensaje** desde otra terminal. La respuesta es `200 OK`.

```bash
curl -i localhost:8080/webhook -d '{"event": "hello"}'
```

En PowerShell:

```powershell
Invoke-RestMethod -Method Post http://localhost:8080/webhook -Body '{"event": "hello"}'
```

**3. Entrégalo a tu backend.** Mientras no digas adónde, los mensajes se guardan y luego se tiran. Detén el motor con
`Ctrl+C` y arráncalo con la dirección de tu backend:

```bash
go run ./cmd/ingestor -sink-url http://localhost:9000/events
```

Envía el mensaje otra vez. Tu backend recibe un `POST` con el mismo JSON en unos 10 segundos como mucho. Si no tienes un
backend a mano, usa [este de diez líneas](docs/es/backend.md#un-backend-para-probar).

## Con qué puedes contar

- **Un `200` significa guardado.** El mensaje es JSON válido y está en el disco. Cualquier otra respuesta le dice al emisor
  qué ha fallado.
- **Lo guardado no se pierde.** Llega a tu backend o acaba en la carpeta `failed/` para que lo revises.
- **Un backend caído no es un problema.** El motor sigue intentándolo hasta que vuelve.
- **Nunca acepta lo que no puede guardar.** Con el disco lleno o demasiado en espera, responde `503` para que el emisor lo
  intente más tarde.

Y con qué no:

- **Un mensaje puede llegar dos veces**, por ejemplo tras una caída. Tu backend tiene que
  [ignorar los repetidos](docs/es/backend.md#ignora-los-repetidos).
- **No se mantiene el orden**, salvo que [lo pidas](docs/es/backend.md#mantener-el-orden).
- **Hay una sola copia**, en un solo disco. Si necesitas más, haz copias de seguridad o replica el disco.
- **No hay HTTPS.** Pon delante un [proxy inverso](docs/es/webhooks.md#detrás-de-un-proxy-inverso).

## Los ajustes que vas a necesitar

| Ajuste | Para qué sirve |
| :--- | :--- |
| `SINK_URL` | Adónde entregar los mensajes. |
| `SINK_AUTHORIZATION` | La cabecera `Authorization` que pide tu backend, como `Bearer <token>`. |
| `WEBHOOK_SECRET` | El secreto que compartes con el emisor. Con él, se rechazan las peticiones sin una firma válida. |
| `WEBHOOK_SIGNATURE_SCHEME` | Quién firma: `github`, `stripe`, `slack` o `generic`. |
| `DATA_DIR` | Dónde guardar los mensajes. De forma predeterminada, `./data`. |

Son variables de entorno. Todos, menos los secretos, son también opciones de la línea de comandos: `SINK_URL` es
`-sink-url`. Los demás tienen valores predeterminados que funcionan: consulta
[todos los ajustes](docs/es/configuration.md).

## Guías

| Quiero… | Guía |
| :--- | :--- |
| Conectar GitHub, Stripe, Slack o mi propio emisor | [Recibir webhooks](docs/es/webhooks.md) |
| Escribir el backend que recibe los mensajes | [Entregar a tu backend](docs/es/backend.md) |
| Ejecutarlo con systemd, Docker o Kubernetes | [Despliegue](docs/es/deployment.md) |
| Saber si está bien, o qué le pasa | [Operación](docs/es/operations.md) |
| Cambiar un ajuste | [Configuración](docs/es/configuration.md) |
| Entender qué hace por dentro | [Cómo funciona](docs/es/how-it-works.md) |
| Pasar a una versión más nueva | [Actualización](docs/es/upgrading.md) |
| Cambiar el código | [Desarrollo](docs/es/development.md) |

Además, en inglés: el [registro de cambios](CHANGELOG.md), las [mediciones](docs/benchmarks.md) y
[cómo avisar de un problema de seguridad](SECURITY.md).

## Licencia

Licencia MIT. Copyright © 2026 [OKZGN](https://okzgn.com)
