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
