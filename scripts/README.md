# Scripts de pruebas experimentales P01–P10

Guiones bash para ejecutar **manualmente** sobre el sistema en funcionamiento
(`docker compose up -d` desde la raíz del repo). Cada script guarda su
evidencia en `results/` (ignorado por git; copiar lo relevante al PDF).

## Preparación

```bash
cd <raiz del repo>
docker compose up --build -d
# esperar a que todo esté healthy (~1-2 min la primera vez)
docker compose ps
```

Requisitos del host para los scripts: `bash`, `curl`, `docker compose`,
`psql` no es necesario (se usa `docker compose exec postgres psql`),
`python3` (para parsear JSON; se acepta `python` como alternativa).
Para P04–P06 se necesita `pika` local (`pip install pika`) **o** nada: la
función `publish_event` copia la herramienta al contenedor `servicio-b`.

## Ejecución

```bash
bash scripts/exp/p01_flujo_exitoso.sh
bash scripts/exp/p02_consumidor_fuera.sh
bash scripts/exp/p03_recuperacion.sh
bash scripts/exp/p04_duplicado.sh
bash scripts/exp/p05_fallo_transitorio.sh
bash scripts/exp/p06_no_procesable.sh
bash scripts/exp/p07_saga_compensacion.sh
bash scripts/exp/p08_outbox.sh
bash scripts/exp/p09_grpc.sh
bash scripts/exp/p10_go_indisponible.sh
```

> Ejecutar **en orden**: P02/P03 comparten estado; P10 deja servicio-c
> reiniciado al final. Si algo falla, revisar `docker compose logs <servicio>`.

## Capturas de pantalla obligatorias

Guarde las capturas en `results/capturas/` con los nombres indicados. Tome cada
captura cuando el script haya terminado la comprobación correspondiente; si una
prueba requiere una pantalla distinta (por ejemplo, RabbitMQ Management), capture
esa vista antes de continuar o detener el servicio. Mantenga visible el título
Pxx y el dato que demuestra el resultado. No recorte identificadores, estados,
contadores ni marcas de tiempo relevantes. Las capturas complementan los archivos
de texto/JSON que los scripts ya guardan en `results/`.

| Prueba | Archivo sugerido | Qué debe quedar visible |
|---|---|---|
| P01 | `P01_flujo_exitoso.png` | Salida del script con el pedido `CONFIRMADO` y la reserva `CONFIRMADA`; incluya la consulta de pago `APROBADO` y los eventos de auditoría con el mismo `correlacionId`. Puede ser una captura de terminal y otra de consultas SQL si no caben legiblemente. |
| P02 | `P02_consumidor_pendiente.png` y `P02_consumidor_recuperado.png` | Primero, `servicio-c` detenido y el contador de `c.auditoria` antes del reinicio; después, contador tras reiniciar y registros de auditoría procesados. RabbitMQ Management puede mostrar la cola y su contador. |
| P03 | `P03_consistencia.png` | Pedido procedente de P02 en estado `CANCELADO`/`FALLIDO`, reserva `LIBERADA` y pago ausente o rechazado; además, el segundo pedido con estado `CONFIRMADO`. |
| P04 | `P04_idempotencia.png` | Publicación de dos copias con el mismo `eventId` y consulta de notificaciones cuyo resultado sea exactamente 1 para `REENTREGA_MANUAL`. |
| P05 | `P05_reintentos.png` | Logs de `servicio-b` donde se vean los dos reintentos y el procesamiento final; añada la consulta que confirme una notificación. Use `docker compose logs --since=2m servicio-b` si no dejó logs en seguimiento. |
| P06 | `P06_dlq.png` y `P06_sin_bloqueo.png` | RabbitMQ Management con `saga.dlq` mostrando el mensaje en DLQ (o salida equivalente de `cola_pending`); luego, consultas que indiquen que el mensaje fallido no creó notificación y que el evento sano posterior sí fue procesado. |
| P07 | `P07_compensacion.png` | Consulta/salida conjunta que muestre pedido `CANCELADO`, reserva `LIBERADA`, pago `RECHAZADO` con motivo, notificación de rechazo y stock repuesto. |
| P08 | `P08_outbox_pendiente.png` y `P08_outbox_recuperado.png` | Con RabbitMQ detenido, evento persistido en outbox con `publicado_en` nulo; tras reiniciar, evento publicado, cero pendientes y efectos finales sin duplicados. |
| P09 | `P09_grpc_directo.png` y `P09_flujo_java_go.png` | Respuestas de `grpcurl` para aprobación y rechazo; además, salida/consulta del pedido real por API que confirma la llamada Java→Go y el pago asociado. Si hace falta, use dos capturas para las dos respuestas directas. |
| P10 | `P10_go_indisponible.png` y `P10_recuperacion.png` | Servicio Go detenido, tiempo de respuesta/deadline y pedido compensado sin éxito falso; tras reiniciar, servicio saludable y nuevo pedido `CONFIRMADO`. |

Para la evidencia de RabbitMQ, abra `http://localhost:15672`, entre en **Queues
and Streams** y capture la cola `c.auditoria` (P02) o `saga.dlq` (P06), con el
contador visible. Para evidencias SQL, use la terminal que ejecuta las consultas
del script o ejecute las consultas indicadas en la sección siguiente; capture el
resultado y la conexión/base de datos identificable. No incluya contraseñas ni
valores de `.env` en las imágenes. Si un resultado no cabe en una captura, divídalo
en varias imágenes conservando el prefijo Pxx.

## Detalle por prueba

### P01 — Flujo distribuido exitoso
Crea un pedido con tarjeta válida. Evidencia esperada:
- `POST /api/pedidos` → `201` con `estado=CONFIRMADO`, `reservaId`, `pagoId`.
- `GET /b/reservas/pedido/{id}` → `CONFIRMADA` (tras `pago.procesado`).
- `pagos` en `servicio_c`: fila `APROBADO`.
- `auditoria` en `servicio_c`: `reserva.creada`, `pago.procesado`,
  `pedido.confirmado` con el mismo `correlacionId`.

### P02 — Consumidor fuera de servicio
Detiene `servicio-c` (que consume `c.auditoria`), genera un pedido (el pago
falla y se compensa), comprueba mensajes pendientes en `c.auditoria`
(`cola_pending`), reinicia y verifica que se procesan.

### P03 — Recuperación y consistencia eventual
Verifica que los estados convergen: pedido `CANCELADO`, reserva `LIBERADA`,
sin pago aprobado; luego un segundo pedido `CONFIRMADO` demuestra el estado
final coherente en los tres servicios.

### P04 — Entrega duplicada
Publica dos copias del **mismo** `eventId` (`publish_event.py --copies 2`).
Verificación: `notificaciones` con `detalle=REENTREGA_MANUAL` debe ser **1**
(idempotencia por `eventId`), no 2.

### P05 — Error transitorio
`publish_event.py --header x-simular-fallos=2`: el consumidor falla 2 veces,
reintenta (visible en logs: "Reintento programado") y finalmente procesa.
Evidencia: notificación creada + logs de reintento.

### P06 — Mensaje no procesable
`x-simular-fallos=99`: agota `MAX_REINTENTOS=3`, el mensaje va a `saga.dlq`
(verificar en Management UI `http://localhost:15672` → colas → `saga.dlq`,
o `cola_pending saga.dlq`), **no** genera notificación, y un evento sano
después sí se procesa (no hay bloqueo).

### P07 — Saga y compensación
Pedido con tarjeta `4000000000000002`: reserva creada → pago `RECHAZADO` →
compensación `liberar` → pedido `CANCELADO`. Evidencia: reserva `LIBERADA`,
stock repuesto, pago `RECHAZADO` con motivo `TARJETA_RECHAZADA`, notificación
`PAGO_RECHAZADO`.

### P08 — Caída del broker / Outbox
`docker compose stop rabbitmq` → crear pedido (estado local persiste,
`outbox_eventos.publicado_en IS NULL`) → `docker compose start rabbitmq` →
el relay despacha y los consumidores procesan sin duplicar efectos
(contar filas antes/después).

### P09 — Interoperabilidad gRPC
- `grpcurl` directo a `servicio-c:50051` (`ProcesarPago`) con tarjeta OK y
  con tarjeta de rechazo.
- Pedido real por la API que usa internamente la llamada Java→Go.

### P10 — Go indisponible
`docker compose stop servicio-c` → `POST /api/pedidos` → el cliente gRPC
aplica deadline (`GRPC_TIMEOUT_MS`, default 4000 ms), el pedido queda
`CANCELADO` con compensación (nunca éxito falso) → `docker compose start
servicio-c` → nuevo pedido `CONFIRMADO`.

## Herramientas

- `scripts/tools/publish_event.py` — publica un JSON a un exchange con
  headers AMQP y copias (ver `--help`). Dentro del compose:
  `docker compose exec servicio-b python /app/scripts/tools/publish_event.py ...`
- RabbitMQ Management: `http://localhost:15672` (usuario/pass de `.env`).
- Consultas SQL de apoyo (dentro de `docker compose exec postgres psql`):
  - `servicio_a`: `SELECT * FROM pedidos; SELECT * FROM outbox_eventos;`
  - `servicio_b`: `SELECT * FROM reservas; SELECT * FROM notificaciones;
    SELECT * FROM eventos_procesados;`
  - `servicio_c`: `SELECT * FROM pagos; SELECT * FROM auditoria;`
