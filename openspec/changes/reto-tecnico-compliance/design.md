# Technical Design: Reto Técnico Integrador Compliance

## Architecture Decisions & Tradeoffs

### 1. RabbitMQ DLX/DLQ Topology Alignment
- **Problem**: `saga.dlx` is declared as a `direct` exchange across Java (`RabbitConfig.java:27`), Python (`rabbitmq.py:60`), and Go (`rabbitmq.go:84`), while Java (`RabbitConfig.java:54`) and Go (`rabbitmq.go:90`) bind `saga.dlq` using `"#"`. Because `"#"` is only a wildcard in `topic` exchanges, dead-lettered messages with keys `inventario.stock_bajo`, `reserva.creada`, `reserva.liberada`, and `pedido.confirmado` are dropped.
- **Decision**: Change `saga.dlx` from `direct` to `topic` consistently in all three services, and bind `saga.dlq` to `saga.dlx` with routing key `"#"` in all three services.
- **Tradeoff**: Changing an existing exchange type in RabbitMQ causes `PRECONDITION_FAILED` if an old RabbitMQ state persists. Mitigation: reset the RabbitMQ container/volume (`docker compose down -v` or `rabbitmqadmin delete exchange name=saga.dlx`) during rollout and document this note in `README.md`. Alternative (keeping `direct` and duplicating 6+ explicit bindings in every service) is error-prone and violates DRY across polyglot services.

### 2. Publisher Confirms & Outbox Hardening
- **Java (`servicio-a`)**:
  - `application.yml` already sets `spring.rabbitmq.publisher-confirm-type: correlated` and `publisher-returns: true`.
  - In `OutboxService.java`: remove `@Transactional` from `despacharPendientes()` (avoid holding a DB transaction while waiting for broker network ACK). Instead, fetch pending rows, send each with `CorrelationData(evento.getId().toString())`, await `correlationData.getFuture().get(5, TimeUnit.SECONDS)`, and only if `confirm.isAck()` is `true`, update `evento.marcarPublicado()` and save via `TransactionTemplate` (or repository save per event). Log `eventId` (extracted from payload or `OutboxEvento` field) and `correlacionId`.
  - In `RabbitConfig.java`: keep confirm callback logging for diagnostics and add `Jackson2JsonMessageConverter` bean so `RabbitTemplate` and `@RabbitListener` serialize/deserialize JSON cleanly. Note: `OutboxEvento.payload` is already a JSON string; either send raw `Message` with `contentType=application/json` (via `MessageBuilder`) or deserialize/pass `ObjectNode` so `Jackson2JsonMessageConverter` does not double-encode the JSON string. Using `MessageBuilder.withBody(evento.getPayload().getBytes(UTF_8)).setContentType(MessageProperties.CONTENT_TYPE_JSON).setDeliveryMode(MessageDeliveryMode.PERSISTENT).build()` with `rabbitTemplate.send(EXCHANGE, routingKey, message, correlationData)` guarantees zero double-encoding and explicit persistence.
- **Python (`servicio-b`)**:
  - In `servicio-b/app/rabbitmq.py` (`publish_event`): generate `evento = nuevo_evento(...)`, call `ch.confirm_delivery()`, publish with `mandatory=False` (or handle `UnroutableError` if `mandatory=True`; `mandatory=False` is safer for trace events like `reserva.creada` if no queue is bound yet, while `confirm_delivery()` still guarantees broker receipt ACK/NACK). Log `eventId` and `correlacionId` on success and failure.
- **Go (`servicio-c`)**:
  - In `servicio-c/internal/rabbitmq/rabbitmq.go`: in `connectOnce()`, call `ch.Confirm(false)` on the channel used for publishing. Consider using a dedicated publish channel or mutex-protected `PublishWithDeferredConfirmWithContext(ctx, ...)` followed by `confirm.WaitContext(ctx)` with a 5-second timeout. Log `eventId` and `correlacionId` on publish success and failure.
  - **Tradeoff**: `servicio-b` and `servicio-c` retain best-effort publishing (no Outbox table) as permitted by the assignment ("Aplicar Transactional Outbox en al menos una publicación crítica"), while now guaranteeing explicit broker confirm verification and error logging. This boundary is explicitly documented in `README.md`.

### 3. Consumer Bounded Retries & Anti-Fanout Strategy
- **Java (`servicio-a`)**:
  - In `servicio-a/src/main/resources/application.yml`: configure `spring.rabbitmq.listener.simple.retry.enabled: true`, `max-attempts: 3`, `initial-interval: 1000ms`, `multiplier: 2.0`, and `default-requeue-rejected: false`.
  - In `RabbitConfig.java`: register `Jackson2JsonMessageConverter` bean so `StockBajoListener.onStockBajo(Map<String, Object>)` deserializes JSON from `java.stock_bajo` properly.
  - In `AlertaStock.java`, `AlertaStockRepository.java`, and `StockBajoListener.java`: add `eventId` (unique column), `tipo`, `fecha`, `correlacionId`, and `datos` (TEXT) to `AlertaStock`. Before saving, check `alertaStockRepository.existsByEventId(eventId)` (and handle `DataIntegrityViolationException` for concurrency safety). Log `eventId` and `correlacionId`.
- **Go (`servicio-c`)**:
  - In `servicio-c/internal/rabbitmq/rabbitmq.go`: implement bounded retry in `handleAudit()` using existing `MaxRetries = 3` constant and `x-retry-count` header.
  - Extract current retry count from `d.Headers["x-retry-count"]` (handling `int32`, `int64`, `int`, `float64` AMQP numeric decoding).
  - If persistence fails and `retries < MaxRetries`: republish directly to queue `"c.auditoria"` via default exchange `""` (`PublishWithContext(ctx, "", "c.auditoria", ...)`) with `x-retry-count = retries + 1`, then `d.Ack(false)`.
  - If `retries >= MaxRetries` or JSON unmarshal fails: `d.Nack(false, false)` so RabbitMQ routes to `saga.dlx` -> `saga.dlq`.
- **Python (`servicio-b`)**:
  - In `servicio-b/app/consumer.py`:
    - Fix `_reencolar()` to publish to `exchange=""` and `routing_key=method.routing_key`? Wait: on the default exchange `""`, the routing key MUST be the **queue name** (`b.pago_procesado` or `b.pago_rechazado`), not the original topic routing key (`pago.procesado`). Pass `queue_name` into `_on_message` via `functools.partial(_on_message, queue_name=queue)` so `_reencolar()` publishes to `exchange=""` with `routing_key=queue_name`. This completely eliminates retry fan-out to `c.auditoria`.
    - Unify idempotency check, business effect (`confirmar_por_pago` / `registrar_rechazo_pago`), and `EventoProcesado` insert inside a **single** SQLAlchemy `Session` and a **single** `db.commit()` in `_on_message()`. Refactor `inventario.confirmar_por_pago()` and `inventario.registrar_rechazo_pago()` (and `liberar()` when called internally with `commit=False`) so they do not commit prematurely before `EventoProcesado` is staged. Publish outbound `reserva.liberada` event only *after* `db.commit()` succeeds.
    - Expand `EventoProcesado` in `servicio-b/app/models.py` to store `event_id`, `tipo`, `fecha`, `correlacion_id`, `datos`, and `procesado_en`.

### 4. Service Port Alignment & Saga Short-Transaction Boundaries
- **Port Fix (`servicio-a`)**:
  - Add `server:\n  port: ${SERVER_PORT:8081}` at the top of `servicio-a/src/main/resources/application.yml`.
- **Saga Refactoring (`PedidoService.java`)**:
  - Remove `@Transactional` from `crearPedido(PedidoRequest)`.
  - Inject `TransactionTemplate` into `PedidoService`.
  - **TX 1 (Create & Start)**: Save `Pedido` (`PENDIENTE`) + `outboxService.registrarEvento("pedido.creado", ...)` and commit.
  - **Remote Call 1**: Call `inventarioClient.reservar(pedidoId, items)` outside any DB transaction.
  - **TX 2 (Reserved)**: Update `Pedido` with `reservaId` and state `RESERVADO`, save, and commit.
  - **Remote Call 2**: Call `pagoGrpcClient.procesarPago(...)` outside any DB transaction.
  - **TX 3a (Approved)**: Update `Pedido` with `pagoId` and state `CONFIRMADO` + `outboxService.registrarEvento("pedido.confirmado", ...)` and commit.
  - **Compensation Path (Rejected or `PagoGrpcException` after reservation)**: Call `inventarioClient.liberar(reservaId)` outside any DB transaction; catch `ReservaException` to record whether compensation failed; then execute **TX 3b** updating `Pedido` to `CANCELADO` (and if compensation failed, also `outboxService.registrarEvento("compensacion.fallida", ...)` in the same transaction) and commit.
  - **Failure Before Reservation (`ReservaException`)**: Execute **TX 3c** updating `Pedido` to `FALLIDO` with motive and commit.
  - **Tradeoff**: Slightly more verbose than a single `@Transactional` method, but eliminates DB connection pool starvation during remote HTTP/gRPC calls and makes intermediate Saga states (`PENDIENTE`, `RESERVADO`) genuinely observable via `GET /api/pedidos/{id}`.

### 5. Go Idempotent Payment Return
- **File**: `servicio-c/internal/store/store.go` and `servicio-c/internal/pagos/service.go`.
- **Design**: In `InsertPagoIdempotente(ctx, db, pago)`:
  - Keep `INSERT ... ON CONFLICT (evento_id) DO NOTHING`.
  - When `RowsAffected() == 0`, execute `SELECT id, estado, motivo FROM pagos WHERE evento_id = $1` and overwrite `pago.ID`, `pago.Estado`, and `pago.Motivo` with the persisted values.
  - In `Service.ProcesarPago()`: when `!insertado`, derive `aprobado := pago.Estado == "APROBADO"` and `motivo := ""` (dereferencing `pago.Motivo` if non-nil), and return the persisted `pago.ID`, `pago.Estado`, `aprobado`, and `motivo`.

### 6. Scripts, Evidence Archival, Documentation & PDF Deliverable
- **Scripts (`scripts/exp/p01`–`p10`)**:
  - Keep `common.sh:39` `tee "$RESULTS_DIR/${escenario}_crear.json"` as the single writer of `<escenario>_crear.json`.
  - In `p01`, `p02`, `p03`, `p04`, `p07`, `p08`, `p09`, `p10`: remove `| tee "$RESULTS_DIR/..._crear.json"` and `> "$RESULTS_DIR/..._crear.json"` from every `crear_pedido` invocation (use `crear_pedido "..." "..." >/dev/null` where quiet output is desired, or leave stdout to console).
  - In `p04_duplicado.sh`: replace hardcoded UUID with `EVENT_ID="${P04_EVENT_ID:-$(python3 -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || python -c 'import uuid; print(uuid.uuid4())')}"` and inject `$EVENT_ID` into `p04_evento.json`.
- **Evidence Layout**:
  - Keep `results/` in `.gitignore` for ephemeral local runs.
  - Store curated, verified P01–P10 execution outputs in `docs/evidencias/p01/` through `docs/evidencias/p10/` (or `docs/evidencias/p01_*`..`p10_*`) so they are tracked in Git and linkable from both `README.md` and the deliverable PDF.
- **README & Deliverable PDF**:
  - Update `README.md` to cover all missing rubric sections (full contracts including `compensacion.fallida`, Outbox crash-after-publish analysis, REST vs gRPC vs async comparison, limits & guarantees, recovery procedures, `.env.example` guide, P01–P10 evidence links, contributions table, YouTube placeholder).
  - Create editable source `docs/entrega.html` (leveraging existing `arquitectura.html` and `Tabla resumida P01_P10.html` assets) and render `docs/TriCore_Saga_Entrega.pdf` containing all section 07.1 items. Rename/clarify `TriCore_Saga.pdf` (or document in `README.md` that `docs/TriCore_Saga_Entrega.pdf` is the team deliverable and `TriCore_Saga.pdf` is the original prompt).

## Verification Strategy

1. **Build & Boot Verification**:
   - `docker compose down -v && docker compose up --build -d`
   - Verify all 7 containers healthy/running; `curl http://localhost:8081/api/pedidos/00000000-0000-0000-0000-000000000000` returns `404` (confirming port 8081); RabbitMQ Management API shows `saga.dlx` as `topic` and `saga.dlq` bound with `#`.
2. **Unit & Contract Checks**:
   - Java: `mvn test` / `mvn package -DskipTests` compiles cleanly.
   - Go: `go test ./...` / `go vet ./...` passes.
   - Python: `python -m py_compile servicio-b/app/*.py` passes.
3. **End-to-End Experimental Suite (P01–P10)**:
   - Execute `bash scripts/exp/p01_flujo_exitoso.sh` through `p10_go_indisponible.sh`.
   - Verify DLQ receives messages from Java, Python, and Go failure paths (no silent drops, no infinite requeue).
   - Verify P04 passes on consecutive runs without DB wipe.
   - Verify Go duplicate gRPC call returns identical `pago_id`.
   - Archive verified outputs to `docs/evidencias/`.
4. **Deliverable Audit**:
   - Cross-check `README.md`, `docs/evidencias/`, and `docs/TriCore_Saga_Entrega.pdf` against `reto_tecnico_integrador.md` sections 03, 04.A–E, 05, 07.1, and 07.2.
