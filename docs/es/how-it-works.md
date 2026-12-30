# Cómo funciona

[English](../how-it-works.md) · **Español** · [Volver al README](../../README.es.md)

No necesitas esto para usar el motor. Está aquí para cuando quieras saber por qué hace lo que hace.

## La idea

Guardar en un archivo del disco es rápido. Tu backend no siempre lo es. Por eso el motor separa las dos cosas: primero guarda
el mensaje y responde al emisor, y después lo entrega, sin prisa.

Ese archivo se conoce como *write-ahead log* (registro de escritura anticipada) o WAL. De ahí viene el nombre.

## El viaje de un mensaje

```text
   emisor
     │  POST /webhook
     ▼
 1. comprobar       firma, tamaño, JSON válido
     ▼
 2. guardar         ingestions/   varios mensajes a la vez, y después 200
     ▼
 3. cerrar archivo  processing/   cada 10 segundos, o al llegar a 1 MiB
     ▼
 4. entregar        tu backend    varios archivos y mensajes a la vez
     │
     ├── aceptado  ──► cuando termina el archivo entero, se borra
     ├── rechazado ──► failed/
     └── error     ──► se vuelve a intentar más tarde
```

1. **Comprobar.** Lo que no es válido se rechaza aquí, antes de que ocupe disco.
2. **Guardar.** Todos los mensajes que llegan al mismo tiempo se escriben juntos y se fuerzan al disco con un solo `fsync`.
   Cuantos más hay, más caben en cada escritura. Por eso es rápido sin renunciar a la seguridad. Solo entonces recibe cada
   emisor su `200`.
3. **Cerrar el archivo.** Cuando es bastante grande o bastante antiguo, pasa a `processing/` y se abre otro.
4. **Entregar.** Hay `WORKERS` archivos a la vez, y `SINK_CONCURRENCY` mensajes de cada uno. Cada cierto tiempo anota hasta
   dónde ha llegado (el *punto de control*), para no empezar de nuevo tras una caída.

## Qué garantiza, exactamente

**Guardado.** Solo hay un `200` después del `fsync`. Si el disco falla, todos los mensajes de esa escritura reciben un `503`. Es
tan fiable como tu disco: algunos dicen que han guardado cuando no es así.

**Al menos una vez.** Tras una caída, cada archivo que se estaba entregando puede repetir hasta `CHECKPOINT_INTERVAL` - 1 +
`SINK_CONCURRENCY` mensajes: 57 de forma predeterminada. Pueden ser más si un disco lleno no le dejaba anotar el avance. Una
parada ordenada casi no repite nada: solo lo que tu backend no respondió a tiempo, y lo que se había entregado por detrás de un
mensaje atascado.

**Sin perder ninguno.** Un archivo solo se borra después de leerlo hasta el final, con todos sus mensajes entregados o guardados
en `failed/`. Si no puede escribir en `failed/`, conserva el archivo y lo vuelve a intentar.

**Sin desistir a la ligera.** Un mensaje que falla solo va a `failed/` si ocurre todo esto, en este orden:

1. Ha parado su archivo `MAX_LINE_ATTEMPTS` veces seguidas.
2. Vuelve a fallar.
3. Después de eso, tu backend acepta uno de los `SINK_CONCURRENCY` mensajes siguientes del mismo archivo. Si ninguno de ellos
   puede servir de prueba, `SINK_PROBE_URL` tiene que responder `2xx`.
4. Se envía una vez más, por si el backend acababa de volver, y falla.

Lo que se aceptó antes, o en otros archivos, no cuenta. Si fallan varios mensajes, desiste de ellos de uno en uno. La cuenta
empieza de nuevo cuando el motor se reinicia.

**En orden, solo con `WORKERS=1` y `SINK_CONCURRENCY=1`,** y mientras tu backend y tu disco funcionen bien. Un archivo que se deja
para más tarde sale detrás de otros más nuevos.

**Lo que no hace:** copias en otras máquinas, HTTPS ni entregar exactamente una vez.

## Qué hay en la carpeta de datos

| Archivo | Qué es |
| :--- | :--- |
| `ingestions/*.list` | El archivo que se está escribiendo. Un mensaje por línea. |
| `processing/*.list` | Archivos cerrados, en espera o entregándose. |
| `processing/*.list.ckpt` | Hasta dónde ha llegado cada uno. |
| `failed/*.bad` | Mensajes que no se pudieron entregar: número, motivo y mensaje, separados por tabuladores. |
| `failed/*.list` | Archivos enteros de los que se ha desistido. Solo con `MAX_FILE_ATTEMPTS`. |
| `spool.lock` | Impide que dos motores usen la misma carpeta. |

Por un momento también puedes ver:

| Archivo | Qué es |
| :--- | :--- |
| `processing/*.list.gc` | Un archivo entregado que se está borrando. |
| `failed/*.bad.txn` | Mensajes fallidos que se están escribiendo. |
| `processing/*.list.quarantine` | Un archivo entero que se está moviendo a `failed/`. |

Si se mata al motor a medias, termina estos trabajos en el siguiente arranque. No los toques.

Solo el usuario del motor puede leer los archivos, porque contienen lo que trajeran los webhooks. En Windows tienen los permisos
de la carpeta superior: pon `DATA_DIR` en una privada.

## Cuando arranca

Antes de aceptar peticiones pasa a `processing/` lo que quedara en `ingestions/`, termina lo que estuviera a medias y lo pone
todo en cola, de más antiguo a más nuevo.

## Cuando se detiene

Reparte `SHUTDOWN_TIMEOUT` así:

| Hasta el | Qué hace |
| :---: | :--- |
| 60% | Termina las peticiones que ya habían llegado. No acepta más ni empieza más entregas. |
| 85% | Lo guarda todo y cierra el archivo. |
| 90% | Espera a las entregas en camino. Corta las que queden, y las repite en el siguiente arranque. |

## Memoria

No crece con el tráfico: `MAX_BODY_MEMORY` limita las peticiones que llegan, `MAX_INFLIGHT_BYTES` lo que espera al disco, y cada
archivo que se está entregando tiene en memoria hasta `SINK_CONCURRENCY` mensajes.

Cada petición reserva el doble de su tamaño en cuanto empieza a llegar. De forma predeterminada, unas 128 subidas lentas de 1 MiB
llenan el límite, y las demás reciben `503 body_memory_full` durante un máximo de `READ_TIMEOUT`. Un proxy que espere a tener la
petición completa lo evita.
