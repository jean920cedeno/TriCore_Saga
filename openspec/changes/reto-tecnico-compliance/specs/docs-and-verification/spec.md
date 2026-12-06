# Documentation and Verification Specification

## Purpose

Define mandatory requirements for technical documentation (`README.md`), experimental verification scripts (P01–P10), reproducible evidence archival, and the team PDF deliverable required by `reto_tecnico_integrador.md` sections 04.E, 05, 07.1, and 07.2.

## Requirements

### Requirement: Complete Technical Documentation in README.md

`README.md` MUST document all architecture contracts, failure analyses, protocol comparisons, operational procedures, and team metadata required by `reto_tecnico_integrador.md`.

#### Scenario: Complete event, REST, and gRPC contract documentation
- **GIVEN** a reviewer inspects `README.md`
- **WHEN** checking system contracts
- **THEN** `README.md` MUST document:
  - All REST endpoints for `servicio-a` and `servicio-b` (request/response schemas and status codes)
  - The gRPC contract (`proto/pago.proto`, `PagoService.ProcesarPago`, deadline/timeout handling, and `grpcurl` verification commands)
  - All RabbitMQ events, routing keys, exchanges, queues, DLX/DLQ bindings, including `compensacion.fallida` emitted by `servicio-a`.

#### Scenario: Required conceptual and operational analyses
- **GIVEN** a reviewer evaluates sections 04.C, 04.D, 04.E, and 07.2 against `README.md`
- **WHEN** checking the documentation
- **THEN** `README.md` MUST include:
  - Transactional Outbox crash-after-publish analysis (explaining what happens if the dispatcher publishes to RabbitMQ and crashes before updating `publicado_en`, why this yields at-least-once delivery, and how consumer idempotency protects state)
  - Observed differences between REST, gRPC, and asynchronous messaging (coupling, schema enforcement, latency/timeout semantics, temporal decoupling, and use-case fit in `TriCore_Saga`)
  - Explicit **Limits and Guarantees** section (at-least-once delivery, best-effort event publication in `servicio-b`/`servicio-c` vs Outbox in `servicio-a`, manual recovery of `compensacion.fallida`, single PostgreSQL instance with isolated databases)
  - Step-by-step **Recovery Procedures** (broker outage recovery, consumer restart, DLQ inspection/replay, Go gRPC recovery)
  - `.env.example` variable reference guide (without secrets)
  - Team contributions table and YouTube video link placeholder
  - Accurate P01–P10 execution status referencing the committed evidence directory.

### Requirement: Reliable Experimental Scripts (P01–P10) and Reproducible Evidence

All experimental scripts in `scripts/exp/p01`–`p10` MUST execute cleanly without output file truncation collisions, support repeated runs, and produce reproducible evidence stored in the repository.

#### Scenario: No duplicate file redirection collision with common.sh
- **GIVEN** `scripts/lib/common.sh:39` writes `crear_pedido` responses to `$RESULTS_DIR/${escenario}_crear.json` via `tee`
- **WHEN** `p01_flujo_exitoso.sh`, `p02_consumidor_fuera.sh`, `p03_recuperacion.sh`, `p04_duplicado.sh`, `p07_saga_compensacion.sh`, `p08_outbox.sh`, `p09_grpc.sh`, and `p10_go_indisponible.sh` invoke `crear_pedido`
- **THEN** they SHALL NOT pipe or redirect `crear_pedido` stdout back into `$RESULTS_DIR/<escenario>_crear.json` (instead calling `crear_pedido "<escenario>" "..." >/dev/null` or letting stdout display cleanly while reading from `$RESULTS_DIR/<escenario>_crear.json`)
- **AND** `$RESULTS_DIR/<escenario>_crear.json` SHALL always contain valid, non-empty JSON parseable by `pedido_id_de`.

#### Scenario: Parameterized unique eventId in P04
- **GIVEN** `scripts/exp/p04_duplicado.sh` tests duplicate delivery idempotency
- **WHEN** `p04_duplicado.sh` is executed multiple times without wiping PostgreSQL
- **THEN** it SHALL generate a fresh UUID per run (e.g., via `EVENT_ID="${P04_EVENT_ID:-$(python3 -c 'import uuid; print(uuid.uuid4())')}"`) and publish 2 copies with that identical `EVENT_ID`
- **AND** the assertion SHALL verify that `REENTREGA_MANUAL` notification count for that `pedido_id` increases by exactly `1`.

#### Scenario: Curated P01–P10 evidence committed in repository
- **GIVEN** P01–P10 have been executed against the running Docker Compose stack
- **WHEN** evidence outputs are archived
- **THEN** curated, reproducible P01–P10 evidence artifacts MUST be committed under `docs/evidencias/` (keeping ephemeral `results/` gitignored or selectively tracked)
- **AND** every test P01 through P10 MUST have corresponding verifiable evidence files (JSON responses, DB query outputs, RabbitMQ queue counts, or service logs).

### Requirement: Team Deliverable PDF (Section 07.1)

The repository MUST provide a dedicated team deliverable PDF separate from the assignment prompt (`TriCore_Saga.pdf`), containing all elements mandated by `reto_tecnico_integrador.md` section 07.1.

#### Scenario: Complete team deliverable PDF structure
- **GIVEN** `TriCore_Saga.pdf` currently contains the course assignment prompt
- **WHEN** preparing the section 07.1 deliverable
- **THEN** the team deliverable MUST be generated as a dedicated document (e.g., `docs/TriCore_Saga_Entrega.pdf`, with an editable HTML/Markdown source such as `docs/entrega.html` or `docs/entrega.md`) and `TriCore_Saga.pdf` SHALL either be renamed/moved as reference prompt or clearly distinguished
- **AND** the deliverable PDF MUST include:
  1. Cover page (course name, challenge title, group name, full names of all 3 team members)
  2. Accessible GitHub repository URL
  3. YouTube video URL placeholder (clearly marked `[PENDIENTE: URL de YouTube público/no listado]`)
  4. Architecture diagram showing responsibilities, protocols (REST, gRPC, RabbitMQ), and data ownership
  5. P01–P10 summary table with expected result, actual observed result, link to committed evidence in `docs/evidencias/`, and brief conclusion
  6. Participation table (member name, GitHub username, responsibilities, commit/PR links, video timestamp placeholder)
  7. Technical conclusion detailing observed distributed-system issues, resolutions, and remaining limitations.
