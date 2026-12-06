# Saga and Service Contracts Specification

## Purpose

Define mandatory requirements for service port alignment, Saga local transaction boundaries, Go payment idempotency responses, event metadata persistence, and cross-service correlation logging.

## Requirements

### Requirement: Servicio A Port Alignment

`servicio-a` MUST listen on port `8081` by default (configurable via `SERVER_PORT`), matching `docker-compose.yml` (`8081:8081`) and `scripts/lib/common.sh` (`API_A=http://localhost:8081`).

#### Scenario: Direct and Gateway access to servicio-a
- **GIVEN** `servicio-a/src/main/resources/application.yml` defines `server.port: ${SERVER_PORT:8081}`
- **WHEN** `servicio-a` starts inside Docker Compose or locally
- **THEN** it SHALL bind to port `8081`, register with Eureka on port `8081`, respond on `http://localhost:8081/api/pedidos/{id}`, and be reachable through Spring Cloud Gateway on `http://localhost:8080/api/pedidos/{id}`.

### Requirement: Saga Local Transaction Boundaries

`PedidoService.crearPedido()` in `servicio-a` MUST NOT hold a single database transaction across remote REST or gRPC calls. Each Saga state transition MUST commit in its own short local transaction alongside any Outbox event emitted for that transition.

#### Scenario: Intermediate states persisted and observable before remote calls complete
- **GIVEN** a client submits `POST /api/pedidos`
- **WHEN** `PedidoService.crearPedido()` executes
- **THEN** Step 0 SHALL persist `Pedido` in state `PENDIENTE` together with the `pedido.creado` `OutboxEvento` in a short local transaction (`TransactionTemplate`) and commit before calling `InventarioClient.reservar()`
- **AND** after `InventarioClient.reservar()` succeeds, Step 1 SHALL persist `reservaId` and state `RESERVADO` in a short local transaction and commit before calling `PagoGrpcClient.procesarPago()`
- **AND** a concurrent `GET /api/pedidos/{id}` during remote I/O SHALL observe the real committed intermediate state (`PENDIENTE` or `RESERVADO`).

#### Scenario: Atomic terminal transition and Outbox event on confirmation or compensation
- **GIVEN** Step 2 (`PagoGrpcClient.procesarPago()`) returns a result or throws `PagoGrpcException`
- **WHEN** the Saga transitions to a terminal state
- **THEN** if approved, `Pedido` state `CONFIRMADO` + `pagoId` and Outbox event `pedido.confirmado` SHALL commit atomically in one local transaction
- **AND** if payment is rejected or fails after reservation, `InventarioClient.liberar(reservaId)` SHALL execute outside a DB transaction, followed by a short local transaction committing state `CANCELADO` (plus `compensacion.fallida` in Outbox if liberation failed)
- **AND** if reservation failed before acquiring `reservaId`, a short local transaction SHALL commit state `FALLIDO` with the error reason.

### Requirement: Go Payment Idempotency Returns Original Persisted Record

`store.InsertPagoIdempotente()` and `pagos.Service.ProcesarPago()` in `servicio-c` MUST return the originally persisted `pago.ID`, `estado`, `aprobado`, and `motivo` when a duplicate `evento_id` is received.

#### Scenario: Duplicate gRPC ProcesarPago request returns original pago_id
- **GIVEN** a `ProcesarPago` call with `evento_id = U1` previously persisted payment `pago_id = P1` with `estado = APROBADO`
- **WHEN** a retry call arrives with the same `evento_id = U1`
- **THEN** `store.InsertPagoIdempotente()` SHALL detect the conflict on `evento_id`, query the existing row from `pagos` (`id`, `estado`, `motivo`), and populate/return that persisted record
- **AND** `Service.ProcesarPago()` SHALL return `PagoId = P1`, the persisted `Estado`, derived `Aprobado`, and persisted `Motivo` without inserting a second row or republishing a RabbitMQ event.

### Requirement: Persisted Event Metadata and Cross-Service Correlation Logging

Services persisting consumed events MUST store the full required event contract metadata (`event_id`, `tipo`, `fecha`, `correlacion_id`, `datos`), and all three services MUST log `eventId` and `correlacionId` on publish and consume.

#### Scenario: Event metadata persisted in Python eventos_procesados and Java alertas_stock
- **GIVEN** `servicio-b` persists a consumed event in `eventos_procesados` or `servicio-a` persists a stock alert in `alertas_stock`
- **WHEN** the event is processed
- **THEN** `servicio_b.eventos_procesados` MUST persist `event_id`, `tipo`, `fecha`, `correlacion_id`, and `datos` (JSON/text) alongside `procesado_en`
- **AND** `servicio_a.alertas_stock` MUST persist `event_id` (unique), `tipo`, `fecha`, `correlacion_id`, and `datos` alongside `sku`, `stock`, `stock_minimo`, and `recibido_en`
- **AND** `servicio_c.auditoria` MUST continue persisting `event_id`, `tipo`, `fecha` (or payload containing `fecha`), `correlacion_id`, and `payload`.

#### Scenario: Consistent eventId and correlacionId logging across Java, Python, and Go
- **GIVEN** any business event is published or consumed in `servicio-a`, `servicio-b`, or `servicio-c`
- **WHEN** the publish or consume log statement executes
- **THEN** the log entry MUST include both `eventId` and `correlacionId` (in addition to `tipo` / `routingKey`), enabling end-to-end trace filtering by `correlacionId` across all container logs.
