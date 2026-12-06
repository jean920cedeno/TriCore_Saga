# Proposal: Reto Técnico Integrador Compliance Remediation

## Intent

Remediate all technical, reliability, experimental verification, and documentation gaps identified during the audit of `TriCore_Saga` against `reto_tecnico_integrador.md`, bringing the repository and team deliverable into full compliance with all non-video rubric criteria (sections 03, 04.A–E, 05, 07.1, and 07.2).

## Problem Statement

An architectural and codebase audit of `TriCore_Saga` against `reto_tecnico_integrador.md` revealed critical runtime defects, reliability gaps, and missing deliverables:

1. **Service Port Mismatch (`servicio-a`)**: `servicio-a/src/main/resources/application.yml` omits `server.port`, causing Spring Boot to bind to default port `8080` instead of `8081` as mapped in `docker-compose.yml` (`8081:8081`) and expected by `scripts/lib/common.sh` (`API_A=http://localhost:8081`).
2. **Broken DLX/DLQ Routing**: `saga.dlx` is declared as a `direct` exchange across Java (`RabbitConfig.java`), Python (`rabbitmq.py`), and Go (`rabbitmq.go`), while Java and Go bind `saga.dlq` with routing key `"#"`. In RabbitMQ, `"#"` is only a wildcard on `topic` exchanges; dead-lettered messages from `java.stock_bajo` (`inventario.stock_bajo`) and `c.auditoria` (`reserva.creada`, `reserva.liberada`, `pedido.confirmado`) are silently dropped instead of reaching `saga.dlq`.
3. **Unconfirmed Publications & Premature Outbox Marking**:
   - Java `OutboxService.despacharPendientes()` calls `rabbitTemplate.convertAndSend(...)` and immediately executes `evento.marcarPublicado()` without waiting for broker publisher confirmation via `CorrelationData`.
   - Python `rabbitmq.publish_event()` never enables `ch.confirm_delivery()`.
   - Go `rabbitmq.Client.Publish()` never enables `ch.Confirm(false)` or awaits broker confirmation.
4. **Consumer Reliability Defects & Infinite Requeue Risk**:
   - Java `StockBajoListener` expects `Map<String, Object>` without a configured `Jackson2JsonMessageConverter` bean, has no bounded retry or `default-requeue-rejected: false` policy, and lacks `eventId` idempotency in `alertas_stock`.
   - Go `Client.handleAudit()` defines `MaxRetries = 3` (line 25) as dead code and invokes `d.Nack(false, true)` on persistence errors, causing infinite requeue loops.
   - Python `consumer._on_message()` runs `_handle_event()` and `marcar_procesado()` in separate DB sessions/transactions, leaving a crash window for duplicate side effects; `_reencolar()` republishes to `saga.events`, causing unintended fan-out retries to `c.auditoria`.
5. **Saga Transaction Boundary & Idempotency Defects**:
   - Java `PedidoService.crearPedido()` wraps the entire Saga—including synchronous REST (`InventarioClient`) and gRPC (`PagoGrpcClient`) network calls—inside a single `@Transactional` method, holding a DB connection across remote I/O and preventing `GET /api/pedidos/{id}` from observing intermediate states (`PENDIENTE`, `RESERVADO`).
   - Go `store.InsertPagoIdempotente()` ignores conflicts without querying the existing row, causing `Service.ProcesarPago()` to return a newly generated `pago.ID` instead of the original persisted `pago.ID` and `estado`.
6. **Incomplete Event Metadata & Log Correlation**:
   - `eventos_procesados` (Python) and `alertas_stock` (Java) do not persist full required event metadata (`event_id`, `tipo`, `fecha`, `correlacion_id`, `datos`).
   - Publish/consume logs across Java, Python, and Go omit `eventId` and/or `correlacionId` in several paths.
7. **Experimental Script Collisions & Missing Evidence**:
   - `scripts/exp/p01`–`p10` redirect or `tee` `crear_pedido` output to `$RESULTS_DIR/<escenario>_crear.json`, colliding with `common.sh:39` which already writes that same file via `tee`.
   - `scripts/exp/p04_duplicado.sh` hardcodes `eventId` `"11111111-2222-3333-4444-555555555555"`, causing re-runs against a non-clean DB to skip the initial processing.
   - `.gitignore` ignores `results/`, leaving zero reproducible P01–P10 evidence committed in the repository.
8. **Incomplete Documentation & Wrong PDF Deliverable**:
   - `README.md` lacks explicit sections for `compensacion.fallida`, Outbox crash-after-publish analysis, REST vs gRPC vs async messaging comparison, explicit system limits/guarantees, recovery procedures, `.env.example` guide, and team contributions table.
   - `TriCore_Saga.pdf` in the repo root is the assignment prompt rather than the team deliverable PDF required by section 07.1.

## Scope

### In Scope
- RabbitMQ topology alignment (`saga.dlx`/`saga.dlq`), publisher confirms across Java/Python/Go, Outbox confirmation before marking published, bounded consumer retries, and consumer idempotency.
- `servicio-a` port alignment (`8081`), Saga short-transaction refactoring with `TransactionTemplate`, Go idempotent payment lookup, event metadata persistence, and structured `eventId`/`correlacionId` logging.
- Fixes to `scripts/exp/p01`–`p10`, live execution of P01–P10 against Docker Compose, and archival of reproducible evidences in the repository.
- Completion of `README.md` and preparation of the team deliverable PDF (section 07.1) with YouTube link placeholder.

### Out of Scope
- Recording, editing, or uploading the 5–8 minute team YouTube video (section 07.3).
- Rewriting Git history or fabricating commits for team members (team participation commits must be coordinated by the human team members).
- Infrastructure beyond assignment scope (Kubernetes, Redis, Kafka, Circuit Breaker, distributed tracing stacks).

## Success Criteria (Rubric Mapping)

| Rubric Section | Target Outcome |
|---|---|
| **03. Arquitectura mínima** | All 7 Docker Compose containers start cleanly; `servicio-a` binds to `8081`; zero cross-DB access; zero hardcoded IPs. |
| **04.A Diseño y contratos** | `README.md` documents REST, gRPC, and all events (including `compensacion.fallida`), data ownership, and protocol justification. |
| **04.B RabbitMQ y mensajería** | Durable queues, persistent messages, broker publisher confirms in Java/Python/Go, working DLX/DLQ routing for all queues, bounded retries (`<= 3`), no infinite requeue loops, and persisted event metadata. |
| **04.C Saga y Outbox** | Short local transactions expose real intermediate states (`PENDIENTE`, `RESERVADO`, terminal states); Outbox marks published only after broker confirm; crash-after-publish documented; single-transaction consumer idempotency in Python; accurate idempotent return in Go. |
| **04.D Políglota y gRPC** | Java→Python REST, Java→Go gRPC with deadline and unavailability handling, and REST vs gRPC vs async comparison documented in `README.md`. |
| **04.E Despliegue y trazabilidad** | Structured `eventId` and `correlacionId` logs across all 3 services, `.env.example` guide, explicit limits/guarantees, and recovery runbook in `README.md`. |
| **05. Pruebas P01–P10** | Fixed scripts execute cleanly without file truncation collisions; P04 uses unique `eventId` per run; reproducible P01–P10 evidences committed in repo. |
| **07.1–07.2 Entregables** | Team deliverable PDF created separately from assignment prompt with all required sections (YouTube link marked as placeholder); repository meets all 07.2 requirements. |
