# Desarrollo

[English](../development.md) · **Español** · [Volver al README](../../README.es.md)

## Empezar

Necesitas Go 1.26.12 o posterior, y `make`.

```bash
go run ./cmd/ingestor    # arranca el motor
make test-short          # las pruebas rápidas
```

Antes de enviar un cambio:

```bash
make check               # formato, vet, lint, vulnerabilidades y todas las pruebas
```

Necesita [golangci-lint](https://golangci-lint.run/). Lo demás se descarga solo.

## Dónde está cada cosa

| Carpeta | Qué hay |
| :--- | :--- |
| `cmd/ingestor` | El programa: lee los ajustes y arranca las piezas. |
| `internal/server` | Recibe y comprueba las peticiones. |
| `internal/wal` | Guarda en el disco. |
| `internal/spool` | Mueve los archivos de una carpeta a otra, y los recupera al arrancar. |
| `internal/pipeline` | Lee los archivos, entrega, reintenta y desiste. |
| `internal/sink` | Envía a tu backend. |
| `internal/deadletter` | Escribe `failed/`. |
| `internal/admin`, `internal/metrics` | Estado y métricas. |
| `internal/config` | Los ajustes. |
| `internal/e2e` | Pruebas con el programa real. |
| `tools/loadgen` | Generador de carga. |
| `tools/site` | Hace la [página web](https://okzgn.github.io/wal-ingestion-engine-go/es/) a partir de estos documentos. |
| `tools/font` | Dibuja la letra de la página web. |

[Cómo funciona](how-it-works.md) explica cómo encajan.

## Todos los comandos

| Comando | Qué hace |
| :--- | :--- |
| `make build` | Compila `bin/ingestor`. |
| `make test` | Todas las pruebas. |
| `make test-short` | Todas menos las del programa real. |
| `make e2e` | Solo las del programa real. |
| `make race` | Las pruebas, buscando carreras de datos. Necesita un compilador de C. |
| `make lint` | golangci-lint, para Linux y Windows. |
| `make vuln` | Busca vulnerabilidades conocidas. |
| `make check` | Lo que hay que pasar antes de enviar un cambio. |
| `make fmt` | Da formato al código. |
| `make bench` | Mide cuánto se tarda en guardar en el disco. |
| `make loadgen` | Compila el generador de carga, `bin/loadgen`. Consulta las [mediciones](../benchmarks.md). |
| `make docker` | Construye la imagen. |
| `make site` | Construye la página web y la muestra en `localhost:8000`. |
| `make clean` | Borra `bin/`. |
| `make clean-data` | **Borra los mensajes locales**, incluidos los que aún no se han entregado. |

## Pruebas

- Si corriges un error, añade una prueba que falle sin tu cambio y anótala en [regressions.md](../regressions.md).
- `internal/e2e` arranca el programa real, lo mata a medias con `kill -9` y comprueba que no falta ningún mensaje.
- `TestPowerLoss_AcknowledgedMessagesSurvive` hace lo mismo con un corte de luz: solo conserva lo que de verdad se guardó en el
  disco.

GitHub lo ejecuta todo en Linux y Windows con cada push a `main`, con cada pull request y una vez por semana. También arranca el
servicio de systemd y la imagen de Docker, y envía un mensaje a través de cada uno.

## Documentación

El README y las guías están en inglés y en español (`README.es.md` y `docs/es/`). Cambia los dos a la vez.

La [página web](https://okzgn.github.io/wal-ingestion-engine-go/es/) se hace con esos mismos archivos. Cuando subes un cambio a `main`,
GitHub la publica, pero solo si todos los enlaces llevan a algún sitio. Para verla antes, ejecuta `make site`.

- Los textos que solo están en la web se encuentran en `tools/site/text/`, un archivo por idioma.
- El generador conoce el Markdown que usan estos documentos. Si usas otra cosa, te lo dice.
- Las letras las dibuja `tools/font`. Si las cambias, ejecuta `go run ./tools/font tools/site/assets`.

## Publicar una versión

1. Añade un apartado `## vX.Y.Z — YYYY-MM-DD` a `CHANGELOG.md`.
2. Sube los cambios a `main` y espera a que pasen las pruebas en ese commit.
3. Etiqueta ese mismo commit y sube la etiqueta:

   ```bash
   git tag vX.Y.Z
   git push origin vX.Y.Z
   ```

GitHub repite las pruebas y publica los binarios y la imagen. Las etiquetas `latest`, `3` y `3.1` de la imagen se mueven al final,
cuando se ha visto funcionar la nueva.

**No muevas nunca una etiqueta que ya hayas subido.** Puede que Go ya la haya guardado. Si algo sale mal, publica otra versión.

Una versión mayor nueva también cambia la ruta del módulo (`/v3`).
