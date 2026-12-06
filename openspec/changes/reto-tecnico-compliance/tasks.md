# Implementation Tasks: Reto Técnico Integrador Compliance

## Phase 1: Critical Runtime & Messaging Fixes

- [x] 1.1 Align `servicio-a` port to `8081`
  - **Target**: `servicio-a/src/main/resources/application.yml`
  - **Done when**: `server.port: ${SERVER_PORT:8081}` is configured; `servicio-a` listens on `8081` in Docker Compose and responds on `http://localhost:8081/api/pedidos/{id}` as well as via Gateway (`8080`).

- [x] 1.2 Standardize `saga.dlx` as `topic` exchange and bind `saga.dlq` with `"#"` across all 3 services
  - **Targets**:
    - `servicio-a/src/main/java/com/tricore/pedidos/config/RabbitConfig.java` (`TopicExchange sagaDlx()` + `Binding` to `TopicExchange`)
    - `servicio-b/app/rabbitmq.py` (`exchange_type="topic"` for `DLX`, single `ch.queue_bind(queue=DLQ, exchange=DLX, routing_key="#")`)
    - `servicio-c/internal/rabbitmq/rabbitmq.go` (`ExchangeDeclare(DLX, "topic", ...)`)
  - **Done when**: Fresh RabbitMQ startup declares `saga.dlx` as `topic` with zero `PRECONDITION_FAILED` errors, and dead-lettered messages from `java.stock_bajo`, `b.pago_procesado`, `b.pago_rechazado`, and `c.auditoria` all route to `saga.dlq`.

- [x] 1.3 Configure JSON message converter and bounded retries in `servicio-a`
  - **Targets**:
    - `servicio-a/src/main/java/com/tricore/pedidos/config/RabbitConfig.java` (add `Jackson2JsonMessageConverter` bean)
    - `servicio-a/src/main/resources/application.yml` (add `spring.rabbitmq.listener.simple.retry.enabled: true`, `max-attempts: 3`, `initial-interval: 1000ms`, `multiplier: 2.0`, `default-requeue-rejected: false`)
  - **Done when**: `StockBajoListener` deserializes `inventario.stock_bajo` JSON messages without `MessageConversionException`, retries at most 3 total attempts on failure, and routes exhausted messages to `saga.dlq` without infinite requeue.

- [x] 1.4 Implement bounded retries (`MaxRetries = 3`) in Go `c.auditoria` consumer
  - **Target**: `servicio-c/internal/rabbitmq/rabbitmq.go` (`handleAudit`)
  - **Done when**: Persistence errors increment `x-retry-count` and republish directly to queue `"c.auditoria"` (exchange `""`) up to `MaxRetries` (3) with `d.Ack(false)`; when `x-retry-count >= MaxRetries`, `handleAudit` calls `d.Nack(false, false)` so the message routes to `saga.dlq` and never calls `d.Nack(false, true)`.

## Phase 2: Publisher Confirms & Transactional Outbox Hardening

- [x] 2.1 Wait for RabbitMQ broker publisher confirmation before marking Outbox events published in Java
  - **Targets**:
    - `servicio-a/src/main/java/com/tricore/pedidos/infra/OutboxService.java`
    - `servicio-a/src/main/java/com/tricore/pedidos/config/RabbitConfig.java`
  - **Done when**: `despacharPendientes()` sends persistent JSON messages with `CorrelationData`, awaits `correlationData.getFuture().get(5, TimeUnit.SECONDS)`, marks `publicado_en` only when `confirm.isAck()` is `true`, and leaves the row pending on NACK/timeout/exception without holding a long DB transaction across broker I/O.

- [x] 2.2 Enable publisher confirms in Python `servicio-b`
  - **Target**: `servicio-b/app/rabbitmq.py` (`publish_event`)
  - **Done when**: `ch.confirm_delivery()` is invoked before `ch.basic_publish(...)`; unconfirmed/failed publishes log an explicit error with `eventId`, `tipo`, and `correlacionId` and raise to the caller.

- [x] 2.3 Enable publisher confirms in Go `servicio-c`
  - **Target**: `servicio-c/internal/rabbitmq/rabbitmq.go` (`connectOnce`, `Publish`)
  - **Done when**: `ch.Confirm(false)` is enabled on the publishing channel; `Publish()` uses `PublishWithDeferredConfirmWithContext` and waits for confirmation with a bounded timeout, logging an explicit error with `eventId`, `tipo`, and `correlacionId` on NACK or timeout.

## Phase 3: Saga Transaction Boundaries, Idempotency & Traceability

- [x] 3.1 Refactor `PedidoService.crearPedido()` to use short local transactions via `TransactionTemplate`
  - **Target**: `servicio-a/src/main/java/com/tricore/pedidos/application/PedidoService.java`
  - **Done when**: `@Transactional` is removed from `crearPedido()`; each Saga state transition (`PENDIENTE` + `pedido.creado` outbox, `RESERVADO`, `CONFIRMADO` + `pedido.confirmado` outbox, `CANCELADO` + optional `compensacion.fallida` outbox, `FALLIDO`) commits in its own short `TransactionTemplate` block, and remote REST/gRPC calls execute outside DB transactions.

- [x] 3.2 Unify Python consumer idempotency and business effect in a single DB transaction and scope retries to target queue
  - **Targets**:
    - `servicio-b/app/consumer.py`
    - `servicio-b/app/inventario.py`
    - `servicio-b/app/models.py`
  - **Done when**: `_on_message()` checks/inserts `EventoProcesado` (storing `event_id`, `tipo`, `fecha`, `correlacion_id`, `datos`) and applies business mutations within one SQLAlchemy `Session` and one `db.commit()`; outbound events (`reserva.liberada`) publish only after commit; `_reencolar()` republishes to default exchange `""` with `routing_key=queue_name` so `c.auditoria` receives zero retry fan-out.

- [x] 3.3 Add `eventId` idempotency and full event metadata to Java `AlertaStock` and `StockBajoListener`
  - **Targets**:
    - `servicio-a/src/main/java/com/tricore/pedidos/domain/AlertaStock.java`
    - `servicio-a/src/main/java/com/tricore/pedidos/repository/AlertaStockRepository.java`
    - `servicio-a/src/main/java/com/tricore/pedidos/infra/StockBajoListener.java`
  - **Done when**: `alertas_stock` persists unique `event_id`, `tipo`, `fecha`, `correlacion_id`, and `datos`; duplicate `inventario.stock_bajo` deliveries with the same `eventId` are skipped without inserting duplicate rows.

- [x] 3.4 Return original persisted payment record on duplicate `evento_id` in Go `servicio-c`
  - **Targets**:
    - `servicio-c/internal/store/store.go` (`InsertPagoIdempotente`)
    - `servicio-c/internal/pagos/service.go` (`ProcesarPago`)
  - **Done when**: On `ON CONFLICT (evento_id) DO NOTHING` (`RowsAffected() == 0`), `InsertPagoIdempotente` queries the existing `id`, `estado`, `motivo` from `pagos` and populates `pago`; `ProcesarPago` returns the persisted `PagoId`, `Estado`, `Aprobado`, and `Motivo`.

- [x] 3.5 Standardize `eventId` and `correlacionId` logging across Java, Python, and Go
  - **Targets**:
    - `servicio-a/src/main/java/com/tricore/pedidos/infra/OutboxService.java`
    - `servicio-a/src/main/java/com/tricore/pedidos/infra/StockBajoListener.java`
    - `servicio-b/app/rabbitmq.py`
    - `servicio-b/app/consumer.py`
    - `servicio-c/internal/rabbitmq/rabbitmq.go`
  - **Done when**: Every publish and consume log line across all 3 services includes both `eventId` and `correlacionId`.

## Phase 4: Experimental Scripts & Reproducible Evidence

- [x] 4.1 Fix `crear_pedido` output redirection collisions in P01–P10 scripts
  - **Targets**:
    - `scripts/exp/p01_flujo_exitoso.sh`
    - `scripts/exp/p02_consumidor_fuera.sh`
    - `scripts/exp/p03_recuperacion.sh`
    - `scripts/exp/p04_duplicado.sh`
    - `scripts/exp/p07_saga_compensacion.sh`
    - `scripts/exp/p08_outbox.sh`
    - `scripts/exp/p09_grpc.sh`
    - `scripts/exp/p10_go_indisponible.sh`
  - **Done when**: None of the scripts redirect or `tee` `crear_pedido` output back into `$RESULTS_DIR/<escenario>_crear.json` (relying on `scripts/lib/common.sh:39`), and `pedido_id_de` reliably parses every generated JSON file.

- [x] 4.2 Parameterize `eventId` per run in `p04_duplicado.sh`
  - **Target**: `scripts/exp/p04_duplicado.sh`
  - **Done when**: `p04_duplicado.sh` generates a unique UUID per run (overridable via `P04_EVENT_ID`), publishes 2 copies with that identical UUID, and passes consistently on repeated runs without wiping PostgreSQL.

- [x] 4.3 Execute P01–P10 against live Docker Compose stack and archive reproducible evidence (all 10 experiments P01–P10 executed live with exit code 0; 82 evidence files archived in `docs/evidencias/p01/`..`p10/` plus `docs/evidencias/entorno_verificacion.txt`)
  - **Targets**: `docs/evidencias/` (tracked in Git; keep `results/` in `.gitignore`)
  - **Done when**: All 10 experiments (P01–P10) execute cleanly against `docker compose up --build -d` and curated, verifiable outputs for P01–P10 are committed under `docs/evidencias/`.

## Phase 5: Documentation & Deliverables

- [x] 5.1 Complete `README.md` to satisfy all rubric documentation criteria
  - **Target**: `README.md`
  - **Done when**: `README.md` includes complete REST/gRPC/event contracts (including `compensacion.fallida`), Outbox crash-after-publish analysis, REST vs gRPC vs async messaging comparison, explicit Limits & Guarantees section, Recovery Procedures, `.env.example` reference guide, P01–P10 links to `docs/evidencias/`, team contributions table, and YouTube placeholder.

- [x] 5.2 Create team deliverable PDF separate from assignment prompt (section 07.1) (LaTeX source `docs/TriCore_Saga_Entrega.tex` following `formato.tex` style, compiled via Tectonic to `docs/TriCore_Saga_Entrega.pdf`)
  - **Targets**:
    - `docs/TriCore_Saga_Entrega.tex`
    - `docs/TriCore_Saga_Entrega.pdf`
  - **Done when**: `docs/TriCore_Saga_Entrega.pdf` contains cover page, GitHub repo link, YouTube placeholder, architecture diagram, P01–P10 summary table with links to `docs/evidencias/`, participation table, and technical conclusion, clearly distinguished from the assignment prompt `TriCore_Saga.pdf`.

- [ ] 5.3 Verify team Git participation readiness (section 07.2) (in progress: team full names and verified commits for `jean920cedeno`, `DevTorres404`, and `MelanieTomala` are documented; only collaborator push/PR merge to `jean920cedeno/TriCore_Saga` remains)
  - **Target**: Git commit history & participation table in `README.md` and `docs/TriCore_Saga_Entrega.pdf`
  - **Done when**: Team members' GitHub usernames, responsibilities, and real commit/PR references are verified and documented without fabricating or rewriting Git history.
