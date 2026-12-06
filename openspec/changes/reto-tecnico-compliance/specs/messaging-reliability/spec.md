# Messaging Reliability Specification

## Purpose

Define mandatory reliability guarantees for RabbitMQ publication, dead-letter routing, bounded retry handling, and idempotent consumption across `servicio-a` (Java), `servicio-b` (Python), and `servicio-c` (Go).

## Requirements

### Requirement: Publisher Confirms and Explicit Failure Handling

All three services MUST enable RabbitMQ publisher confirms for business event publication and handle broker NACKs or confirmation timeouts explicitly.

#### Scenario: Java Outbox marks event published only after broker ACK
- **GIVEN** an unpublished `OutboxEvento` row exists in `servicio_a.outbox_eventos`
- **WHEN** `OutboxService.despacharPendientes()` publishes the message to `saga.events` using `RabbitTemplate` with a `CorrelationData` handle
- **THEN** the dispatcher SHALL wait for `correlationData.getFuture().get(timeout, TimeUnit.SECONDS)`
- **AND** it SHALL call `evento.marcarPublicado()` and save ONLY if `confirm.isAck()` is `true`
- **AND** if `confirm.isAck()` is `false` or waiting times out/throws, the row SHALL remain unpublished (`publicado_en IS NULL`) and a warning log containing `eventId` and `correlacionId` SHALL be emitted for retry on the next scheduled cycle.

#### Scenario: Python publisher confirms delivery before returning
- **GIVEN** `servicio-b` publishes a business event via `servicio-b/app/rabbitmq.py` (`publish_event`)
- **WHEN** the channel is opened
- **THEN** `ch.confirm_delivery()` MUST be called before `ch.basic_publish(..., mandatory=True)` (or confirmed publish)
- **AND** if the broker rejects or fails to confirm delivery, `publish_event()` MUST log the failure with `eventId`, `tipo`, and `correlacionId` and raise an exception to the caller.

#### Scenario: Go publisher confirms delivery before returning
- **GIVEN** `servicio-c` publishes a payment event via `servicio-c/internal/rabbitmq/rabbitmq.go` (`Client.Publish`)
- **WHEN** the AMQP channel is initialized in `connectOnce()`
- **THEN** `ch.Confirm(false)` MUST be enabled on the publishing channel
- **AND** `Publish()` MUST use `PublishWithDeferredConfirmWithContext` (or await the confirmation channel with a bounded timeout)
- **AND** if the broker returns NACK or confirmation times out, `Publish()` MUST log an explicit error containing `eventId`, `tipo`, and `correlacionId`.

### Requirement: Consistent DLX and DLQ Topology

Dead-lettered messages from every business queue across Java, Python, and Go MUST route reliably to `saga.dlq`.

#### Scenario: Unified topic DLX routing for all dead-lettered queues
- **GIVEN** `saga.dlx` is declared consistently as a durable `topic` exchange in `servicio-a` (`RabbitConfig.java`), `servicio-b` (`rabbitmq.py`), and `servicio-c` (`rabbitmq.go`)
- **AND** `saga.dlq` is bound to `saga.dlx` with routing key `"#"`
- **WHEN** a message is rejected without requeue (`requeue=false`) from `java.stock_bajo` (`inventario.stock_bajo`), `b.pago_procesado` (`pago.procesado`), `b.pago_rechazado` (`pago.rechazado`), or `c.auditoria` (`reserva.creada`, `reserva.liberada`, `pedido.confirmado`, `pago.procesado`, `pago.rechazado`)
- **THEN** RabbitMQ MUST route the dead-lettered message into `saga.dlq` with zero silent drops.

#### Scenario: Clean exchange recreation on type migration
- **GIVEN** an existing RabbitMQ volume previously declared `saga.dlx` as `direct`
- **WHEN** the environment is reset or started fresh via Docker Compose
- **THEN** all three services SHALL declare `saga.dlx` with identical attributes (`type=topic`, `durable=true`) without `PRECONDITION_FAILED` channel errors.

### Requirement: Java Consumer Deserialization, Bounded Retries, and Idempotency

`StockBajoListener` in `servicio-a` MUST deserialize JSON payloads reliably, bound transient retries before routing to `saga.dlq`, and prevent duplicate `alertas_stock` records for repeated `eventId` deliveries.

#### Scenario: JSON deserialization of stock alert events
- **GIVEN** `servicio-b` publishes an `inventario.stock_bajo` JSON message with `content_type=application/json`
- **WHEN** `StockBajoListener.onStockBajo()` receives the message from `java.stock_bajo`
- **THEN** Spring AMQP MUST use a configured `Jackson2JsonMessageConverter` bean to deserialize the JSON payload without `MessageConversionException`.

#### Scenario: Bounded retry and DLQ routing on consumer failure
- **GIVEN** `StockBajoListener` encounters an unhandled exception while processing a message
- **WHEN** Spring AMQP retry is configured with `max-attempts: 3` and `default-requeue-rejected: false`
- **THEN** the listener SHALL retry at most 2 additional times (3 total attempts)
- **AND** after exhaustion it SHALL reject the message without requeue so RabbitMQ routes it to `saga.dlx` -> `saga.dlq` without infinite requeue loops.

#### Scenario: Duplicate stock alert ignored by eventId
- **GIVEN** an `inventario.stock_bajo` event with `eventId = E1` was already persisted in `servicio_a.alertas_stock`
- **WHEN** a duplicate message with `eventId = E1` arrives on `java.stock_bajo`
- **THEN** `StockBajoListener` SHALL detect the existing `event_id` (via unique constraint or lookup), skip inserting a duplicate row, ACK the message, and log the duplicate skip with `eventId` and `correlacionId`.

### Requirement: Go Audit Consumer Bounded Retries

`Client.handleAudit()` in `servicio-c` MUST enforce `MaxRetries = 3` using `x-retry-count` and route exhausted messages to `saga.dlq` instead of requeuing infinitely.

#### Scenario: Transient persistence error retried up to MaxRetries
- **GIVEN** `c.auditoria` receives a valid JSON event and `store.RegistrarAuditoria()` returns a transient error
- **WHEN** header `x-retry-count` is less than `MaxRetries` (3)
- **THEN** `handleAudit()` MUST republish the message directly to queue `c.auditoria` (via default exchange `""`, routing key `"c.auditoria"`) with `x-retry-count` incremented by 1, and ACK the original delivery.

#### Scenario: Exhausted retries route to DLQ
- **GIVEN** `c.auditoria` receives a message whose `x-retry-count` is greater than or equal to `MaxRetries` (3) and persistence fails
- **WHEN** `handleAudit()` handles the error
- **THEN** it MUST call `d.Nack(false, false)` so RabbitMQ routes the message to `saga.dlx` -> `saga.dlq`
- **AND** it SHALL NOT call `d.Nack(false, true)`.

### Requirement: Python Single-Transaction Idempotency and Scoped Retries

`servicio-b` MUST persist the business effect and the `eventos_procesados` idempotency marker atomically in a single DB transaction, and retries MUST target only the failing queue.

#### Scenario: Atomic business effect and idempotency record
- **GIVEN** `consumer._on_message()` receives a `pago.procesado` or `pago.rechazado` event with `eventId = E2`
- **WHEN** the handler executes business state changes (`confirmar_por_pago` or `registrar_rechazo_pago`)
- **THEN** checking/inserting `EventoProcesado(event_id=E2, ...)` and applying the business mutation MUST execute within the same SQLAlchemy `Session` and commit in a single database transaction
- **AND** if a crash occurs before `db.commit()`, neither the business effect nor `eventos_procesados` SHALL be persisted; if `db.commit()` succeeds before ACK, a redelivery SHALL find `E2` in `eventos_procesados` and ACK without duplicating the business effect.

#### Scenario: Retry republishes directly to the originating queue without fan-out
- **GIVEN** `consumer._on_message()` fails transiently while processing a message from `b.pago_procesado` or `b.pago_rechazado` and `x-retry-count < MAX_REINTENTOS`
- **WHEN** `_reencolar()` schedules a retry
- **THEN** it MUST publish to the default exchange `""` with `routing_key` set to the originating queue name (e.g., `b.pago_procesado` or `b.pago_rechazado`) instead of `saga.events`
- **AND** `c.auditoria` MUST NOT receive duplicate retry copies of the message.
