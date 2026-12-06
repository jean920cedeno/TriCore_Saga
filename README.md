# TriCore Saga — Más allá de REST: sistemas distribuidos orientados a eventos

Arquitectura distribuida políglota (**Java + Python + Go**) que combina comunicación síncrona (REST y gRPC), mensajería asíncrona (RabbitMQ) y coordinación de un proceso de negocio mediante el patrón **Saga con compensaciones persistentes** y **Transactional Outbox**.

- **Repositorio:** `https://github.com/jean920cedeno/TriCore_Saga`
- **Documento entregable del equipo (sección 07.1):** [`docs/TriCore_Saga_Entrega.pdf`](docs/TriCore_Saga_Entrega.pdf) (fuente LaTeX en [`docs/TriCore_Saga_Entrega.tex`](docs/TriCore_Saga_Entrega.tex), compilada con Tectonic)
- **Enunciado de referencia:** [`TriCore_Saga.pdf`](TriCore_Saga.pdf) / [`reto_tecnico_integrador.md`](reto_tecnico_integrador.md)
- **Diagrama interactivo de arquitectura:** [`arquitectura.html`](arquitectura.html)
- **Video de demostración (YouTube):** `[Pendiente: insertar enlace público o no listado de YouTube]`

---

## 1. Dominio de negocio y arquitectura

**Dominio:** Comercio electrónico — procesamiento distribuido de un pedido.

```text
POST /api/pedidos (Gateway :8080 -> Servicio A :8081)
   │
   ├─ (1) TX 1 local: crea pedido (PENDIENTE) + outbox (pedido.creado)
   ├─ (2) REST síncrono -> Servicio B (:8000) POST /reservas
   ├─ (3) TX 2 local: guarda reservaId y estado RESERVADO
   ├─ (4) gRPC unary (deadline 4000 ms) -> Servicio C (:50051) PagoService.ProcesarPago
   └─ (5) Resultado:
        ├─ Aprobado  -> TX 3a: estado CONFIRMADO + outbox (pedido.confirmado)
        │               + eventos asíncronos (pago.procesado -> B confirma reserva; auditoría en C)
        └─ Rechazado / error gRPC -> Compensación REST -> Servicio B POST /reservas/{id}/liberar
                        -> TX 3b: estado CANCELADO (+ outbox compensacion.fallida si falla la liberación)
```

### Componentes y propiedad de datos

PostgreSQL corre en una instancia única dentro de Docker Compose, pero **cada servicio es autoridad exclusiva de su propia base de datos lógica** (inicializadas en `infra/postgres/init.sql`); ningún servicio lee ni escribe tablas de otro.

| Componente | Tecnología / Puerto | Responsabilidad | Descubrimiento / Red | Base de datos lógica y tablas propias |
|---|---|---|---|---|
| **Eureka** | Spring Cloud Eureka (`:8761`) | Registro y descubrimiento de `servicio-a` | Red Docker Compose | Sin persistencia de negocio |
| **API Gateway** | Spring Cloud Gateway (`:8080`) | Punto de entrada HTTP (`/api/**` y `/b/**`) | Eureka para A; DNS Compose para B | Sin persistencia de negocio |
| **Servicio A** | Java 21 · Spring Boot (`:8081`) | Orquestador de la Saga, autoridad de pedidos, Transactional Outbox y alertas de stock | Registrado en Eureka (`servicio-a`) | `servicio_a`: `pedidos`, `pedido_items`, `outbox_eventos`, `alertas_stock` |
| **Servicio B** | Python 3 · FastAPI (`:8000`) | Autoridad de inventario y reservas; consumidor de eventos de pago y emisor de eventos de reserva/stock | DNS Docker Compose (`servicio-b`) | `servicio_b`: `inventario`, `reservas`, `reserva_items`, `notificaciones`, `eventos_procesados` |
| **Servicio C** | Go · gRPC (`:50051`) + Health (`:8082`) | Autoridad de pagos (servidor gRPC unary), productor de eventos de pago y consumidor de auditoría | DNS Docker Compose (`servicio-c`) | `servicio_c`: `pagos`, `auditoria` |
| **RabbitMQ** | RabbitMQ 3.13 (`:5672`, UI `:15672`) | Broker AMQP con exchange `saga.events`, DLX `saga.dlx` y DLQ `saga.dlq` | DNS Docker Compose (`rabbitmq`) | Colas durables y mensajes persistentes |

---

## 2. Contratos de comunicación

### 2.1 Contratos REST (síncronos)

#### Servicio A — Pedidos (vía Gateway `http://localhost:8080` o directo `http://localhost:8081`)

| Método y ruta | Cuerpo de solicitud | Respuestas y códigos HTTP |
|---|---|---|
| `POST /api/pedidos` | `{"clienteId": "cli-001", "items": [{"sku": "SKU-001", "cantidad": 2}], "pago": {"montoCentavos": 2599, "moneda": "USD", "tarjeta": "4111111111111111", "titular": "Cliente Prueba"}}` | `201 Created`: `{"pedidoId", "clienteId", "estado", "reservaId", "pagoId", "motivoFallo", "creadoEn"}`<br>`400 Bad Request`: datos inválidos (`@Valid`: `clienteId` no vacío, `items` no vacío con `cantidad >= 1`, `montoCentavos >= 1`, `moneda`/`tarjeta`/`titular` obligatorios) |
| `GET /api/pedidos/{id}` | — | `200 OK`: estado persistido del pedido (`PedidoResponse`)<br>`404 Not Found`: pedido inexistente |

#### Servicio B — Inventario y reservas (vía Gateway `http://localhost:8080/b/...` o directo `http://localhost:8000/...`)

| Método y ruta | Cuerpo de solicitud | Respuestas y códigos HTTP |
|---|---|---|
| `POST /reservas` | `{"pedido_id": "<uuid>", "items": [{"sku": "SKU-001", "cantidad": 2}]}` | `201 Created`: `{"reserva_id": "<uuid>", "estado": "ACTIVA"}`<br>`409 Conflict`: SKU desconocido o stock insuficiente<br>`503 Service Unavailable`: error AMQP no controlado |
| `POST /reservas/{reserva_id}/liberar` | — | `200 OK`: `{"reserva_id": "<uuid>", "estado": "LIBERADA"}` (idempotente por estado con bloqueo `FOR UPDATE`)<br>`404 Not Found`: reserva inexistente |
| `GET /reservas/pedido/{pedido_id}` | — | `200 OK`: `{"reserva_id", "pedido_id", "estado"}` (`ACTIVA` \| `CONFIRMADA` \| `LIBERADA`)<br>`404 Not Found`: sin reserva para el pedido |
| `GET /inventario` | — | `200 OK`: lista `[{"sku", "stock", "stock_minimo"}]` ordenada por SKU (`SKU-001`..`SKU-005`, sembrados con stock inicial `100` y mínimo `10`) |
| `GET /health` | — | `200 OK`: `{"status": "ok", "servicio": "servicio-b"}` |

#### Servicio C — Salud HTTP (`http://localhost:8082`)

| Método y ruta | Respuestas y códigos HTTP |
|---|---|
| `GET /health` | `200 OK`: `{"status": "ok", "servicio": "servicio-c"}` |

### 2.2 Contrato gRPC (`proto/pago.proto`)

El Servicio C (Go) expone el servicio `tricore.pagos.PagoService` en el puerto `:50051` con reflexión gRPC habilitada (`reflection.Register`) y el Servicio A (Java) lo invoca desde el flujo real de `PedidoService` con un deadline configurable (`GRPC_TIMEOUT_MS`, por defecto `4000` ms).

```protobuf
service PagoService {
  rpc ProcesarPago(ProcesarPagoRequest) returns (ProcesarPagoResponse);
}
```

- **Solicitud (`ProcesarPagoRequest`):**
  - `pedido_id` (`string`, UUID obligatorio)
  - `evento_id` (`string`, UUID obligatorio usado como clave de idempotencia del intento)
  - `monto_centavos` (`int64`, monto en centavos)
  - `moneda` (`string`, ISO 4217, ej. `"USD"`)
  - `tarjeta` (`string`, número de prueba; se almacena enmascarado `****XXXX`)
  - `titular` (`string`)
- **Respuesta (`ProcesarPagoResponse`):**
  - `aprobado` (`bool`)
  - `pago_id` (`string`, UUID)
  - `estado` (`string`: `APROBADO` \| `RECHAZADO`)
  - `motivo` (`string`, vacío si fue aprobado)
- **Reglas de negocio simuladas en `servicio-c/internal/pagos/service.go`:**
  - `monto_centavos <= 0` → `RECHAZADO` (`MONTO_INVALIDO`)
  - `monto_centavos > 1000000` → `RECHAZADO` (`MONTO_EXCEDE_LIMITE`)
  - `tarjeta` vacía → `RECHAZADO` (`TARJETA_VACIA`)
  - `tarjeta` con prefijo `400000000000` → `RECHAZADO` (`TARJETA_RECHAZADA`, usada en P07 y P09)
  - Resto de casos → `APROBADO`
- **Errores e idempotencia:**
  - `INVALID_ARGUMENT` si `pedido_id` o `evento_id` no son UUID válidos; `INTERNAL` si falla PostgreSQL.
  - Si `evento_id` ya existe en `pagos` (`ON CONFLICT (evento_id) DO NOTHING`), Go consulta y devuelve el `pago_id`, `estado`, `aprobado` y `motivo` originales persistidos sin duplicar cobros ni republicar eventos.
  - Si `servicio-c` está caído o excede el deadline (`DEADLINE_EXCEEDED` / `UNAVAILABLE`), Java nunca devuelve éxito falso: ejecuta la compensación de inventario y deja el pedido `CANCELADO`.

### 2.3 Contratos de eventos RabbitMQ (asíncronos)

- **Exchange principal:** `saga.events` (`topic`, durable)
- **Dead-Letter Exchange:** `saga.dlx` (`topic`, durable)
- **Dead-Letter Queue:** `saga.dlq` (durable, enlazada a `saga.dlx` con routing key `#`)
- **Sobre común JSON (`content_type: application/json`, `delivery_mode: 2` persistente):**

```json
{
  "eventId": "550e8400-e29b-41d4-a716-446655440000",
  "tipo": "pedido.confirmado",
  "fecha": "2026-12-06T12:00:00Z",
  "correlacionId": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
  "datos": { "reservaId": "...", "pagoId": "..." }
}
```

#### Catálogo completo de eventos

| Routing key / `tipo` | Productor | Colas destino y consumidores | Esquema de `datos` | Efecto |
|---|---|---|---|---|
| `pedido.creado` | Servicio A (Outbox) | Traza (disponible en `saga.events`) | `{"clienteId": "...", "items": [{"sku": "...", "cantidad": 2}]}` | Registro del inicio de la Saga |
| `pedido.confirmado` | Servicio A (Outbox) | `c.auditoria` (Servicio C) | `{"reservaId": "<uuid>", "pagoId": "<uuid>"}` | Persiste auditoría idempotente en `servicio_c.auditoria` |
| `compensacion.fallida` | Servicio A (Outbox) | Traza / intervención operativa (en `saga.events`) | `{"reservaId": "<uuid>", "motivo": "..."}` | Señala fallo al liberar reserva durante compensación para intervención manual |
| `reserva.creada` | Servicio B | `c.auditoria` (Servicio C) | `{"reservaId": "<uuid>", "pedidoId": "<uuid>"}` | Auditoría en `servicio_c.auditoria` |
| `reserva.liberada` | Servicio B | `c.auditoria` (Servicio C) | `{"reservaId": "<uuid>", "pedidoId": "<uuid>"}` | Auditoría de compensación en `servicio_c.auditoria` |
| `inventario.stock_bajo` | Servicio B | `java.stock_bajo` (Servicio A) | `{"sku": "SKU-001", "stock": 4, "stockMinimo": 10}` | Persiste alerta idempotente en `servicio_a.alertas_stock` |
| `pago.procesado` | Servicio C | `b.pago_procesado` (Servicio B) y `c.auditoria` (Servicio C) | `{"pagoId": "<uuid>", "estado": "APROBADO", "motivo": ""}` | B transiciona reserva `ACTIVA` → `CONFIRMADA`; C audita |
| `pago.rechazado` | Servicio C | `b.pago_rechazado` (Servicio B) y `c.auditoria` (Servicio C) | `{"pagoId": "<uuid>", "estado": "RECHAZADO", "motivo": "..."}` | B crea notificación `PAGO_RECHAZADO` y libera reserva si sigue `ACTIVA`; C audita |

#### Colas durables, reintentos acotados e idempotencia

| Cola durable | Bindings en `saga.events` | Consumidor | Política de reintentos y DLQ | Protección de idempotencia |
|---|---|---|---|---|
| `java.stock_bajo` | `inventario.stock_bajo` | Servicio A (`StockBajoListener`) | Spring AMQP retry: `max-attempts: 3` (backoff 1 s × 2), `default-requeue-rejected: false` → `saga.dlx` → `saga.dlq` | `alertas_stock.event_id` con restricción `UNIQUE` + verificación previa |
| `b.pago_procesado` | `pago.procesado` | Servicio B (`consumer.py`) | Header `x-retry-count` (máx. 3), republicación dirigida vía exchange `""` a `b.pago_procesado` (sin fan-out) → `basic_nack(requeue=False)` → `saga.dlq` | `eventos_procesados(event_id PK)` + efecto de negocio en una sola transacción SQLAlchemy |
| `b.pago_rechazado` | `pago.rechazado` | Servicio B (`consumer.py`) | Header `x-retry-count` (máx. 3), republicación dirigida vía exchange `""` a `b.pago_rechazado` (sin fan-out) → `basic_nack(requeue=False)` → `saga.dlq` | `eventos_procesados(event_id PK)` + efecto de negocio en una sola transacción SQLAlchemy |
| `c.auditoria` | `reserva.creada`, `reserva.liberada`, `pedido.confirmado`, `pago.procesado`, `pago.rechazado` | Servicio C (`handleAudit`) | Header `x-retry-count` (`MaxRetries = 3`), republicación dirigida vía exchange `""` a `c.auditoria` → `d.Nack(false, false)` → `saga.dlq` | `auditoria(event_id PK)` con `INSERT ... ON CONFLICT (event_id) DO NOTHING` |
| `saga.dlq` | `#` en `saga.dlx` (`topic`) | Inspección operativa | Almacena mensajes agotados o malformados sin bloquear las colas activas | N/A |

---

## 3. Justificación de protocolos y diferencias observadas

| Dimensión | REST / HTTP (`A ↔ B`, Gateway) | gRPC / Protobuf (`A → C`) | Mensajería asíncrona RabbitMQ (`A / B / C`) |
|---|---|---|---|
| **Acoplamiento temporal** | Alto: el cliente espera respuesta inmediata | Alto: llamada unary síncrona con deadline estricto (`4000 ms`) | Desacoplado: productores y consumidores no requieren estar activos al mismo tiempo |
| **Contrato y tipado** | Esquemas JSON (Pydantic / Bean Validation); validación en tiempo de ejecución | Contrato binario estricto en `proto/pago.proto` con generación de stubs Java y Go | Contrato JSON de sobre común + payload por `tipo`; validación en consumidor |
| **Latencia y sobrecarga** | Media (HTTP/1.1 + texto JSON); adecuada para CRUD y reservas síncronas | Baja (HTTP/2 + serialización binaria Protobuf); ideal para validación crítica de pago | Mayor latencia extremo a extremo (eventual), pero protege disponibilidad ante picos o caídas |
| **Semántica de errores** | Códigos HTTP (`201`, `404`, `409`, `503`) | Códigos gRPC tipados (`OK`, `INVALID_ARGUMENT`, `DEADLINE_EXCEEDED`, `UNAVAILABLE`, `INTERNAL`) | ACK tras persistencia, reintentos acotados (`x-retry-count` ≤ 3) y aislamiento en `saga.dlq` |
| **Uso en TriCore Saga** | Reservar y liberar inventario necesita confirmar stock de forma inmediata antes de cobrar | Procesar pago exige contrato tipado entre Java y Go, baja latencia y deadline acotado | Propagación de cambios (`pago.*`, `reserva.*`, `pedido.*`, `inventario.stock_bajo`) y auditoría desacoplada |

**Diferencias prácticas observadas en la implementación:**
- En REST (`servicio-a` → `servicio-b`), el rechazo de negocio (stock insuficiente) se expresa naturalmente con `409 Conflict`, mientras que en gRPC (`servicio-a` → `servicio-c`) una tarjeta rechazada es una respuesta de negocio válida (`aprobado=false`, `estado=RECHAZADO`, código gRPC `OK`), separándola claramente de errores de infraestructura (`DEADLINE_EXCEEDED`, `UNAVAILABLE`).
- En mensajería asíncrona, un error durante el consumo nunca debe propagarse como éxito ni quedar en bucle infinito: requiere ACK manual después del `commit`, reintentos acotados sin fan-out hacia otras colas y DLQ operativa (`saga.dlx` tipo `topic` con binding `#`).

---

## 4. Coordinación Saga y Transactional Outbox

### 4.1 Por qué Orquestación en Servicio A

Se eligió **Orquestación** (centralizada en `PedidoService` de `servicio-a`) en lugar de coreografía pura porque el proceso de compra exige un orden estricto (`reservar inventario` → `procesar pago` → `confirmar` o `liberar reserva`) y una compensación explícita ante fallo técnico o rechazo de pago. Centralizar la máquina de estados en `servicio-a` hace visible el estado del proceso en `GET /api/pedidos/{id}` y simplifica la depuración y auditoría.

### 4.2 Transiciones en transacciones locales cortas

`PedidoService.crearPedido()` **no** mantiene una única anotación `@Transactional` durante llamadas de red. Cada transición de estado se ejecuta en su propia transacción local corta mediante `TransactionTemplate`:

1. **TX 1:** Crea `Pedido` en estado `PENDIENTE` y guarda `pedido.creado` en `outbox_eventos` atómicamente.
2. **Llamada remota 1 (fuera de TX):** `POST /reservas` en `servicio-b`. Si falla por stock insuficiente (`409`), **TX 2a** marca el pedido como `FALLIDO`.
3. **TX 2:** Persiste `reservaId` y cambia el pedido a `RESERVADO` (estado intermedio observable vía `GET /api/pedidos/{id}`). Si TX 2 falla localmente, realiza una liberación *best-effort* de la reserva.
4. **Llamada remota 2 (fuera de TX):** `PagoService.ProcesarPago` vía gRPC a `servicio-c` con deadline `4000 ms`.
5. **TX 3a (pago aprobado):** Persiste `pagoId`, cambia el pedido a `CONFIRMADO` y registra `pedido.confirmado` en `outbox_eventos` dentro de la misma transacción.
6. **Compensación + TX 3b (pago rechazado o error gRPC):** Ejecuta `POST /reservas/{id}/liberar` en `servicio-b` fuera de TX (reposición real y persistente de stock) y luego en TX 3b cambia el pedido a `CANCELADO`. Si la liberación falla, registra adicionalmente el evento `compensacion.fallida` en `outbox_eventos` en la misma transacción.

### 4.3 Transactional Outbox y análisis de fallo tras publicar

`OutboxService.despacharPendientes()` consulta filas pendientes (`publicado_en IS NULL`), envía cada mensaje persistente con `CorrelationData`, espera la confirmación del broker (`publisher confirm` con timeout de 5 segundos) **fuera de una transacción de BD abierta**, y solo si `confirm.isAck()` es verdadero actualiza `publicado_en` en una transacción corta.

**¿Qué ocurre si el relay publica el evento, recibe la confirmación (ACK) de RabbitMQ, pero el proceso Java cae justo antes de actualizar `publicado_en` en PostgreSQL?**

1. El mensaje ya quedó duradero en las colas de RabbitMQ y será entregado a los consumidores.
2. En PostgreSQL, la fila correspondiente en `outbox_eventos` conserva `publicado_en IS NULL`.
3. Cuando `servicio-a` reinicia y el relay ejecuta el siguiente ciclo, detecta la fila pendiente y **vuelve a publicar el mismo mensaje con el mismo `eventId`**.
4. Esto produce una entrega **al menos una vez (*at-least-once*)**, nunca *exactly-once* a nivel de transporte.
5. Los consumidores absorben el duplicado de manera segura mediante idempotencia persistida por `eventId` (`eventos_procesados` en Python, `auditoria.event_id` con `ON CONFLICT DO NOTHING` en Go, y `alertas_stock.event_id UNIQUE` en Java), garantizando que el efecto de negocio se aplique **una sola vez**.

---

## 5. Límites y garantías de la implementación

- **Garantía de entrega:** *At-least-once* en el canal con Outbox (`servicio-a`) combinado con idempotencia por `eventId` en los consumidores de A, B y C.
- **Publisher confirms:** Habilitados en los tres servicios con timeouts acotados (`5 s` en Java, `confirm_delivery()` en Python y `1.5 s` en Go) y registro explícito de fallos con `eventId` y `correlacionId`.
- **Alcance del Transactional Outbox (observado en P08):** Siguiendo el enunciado (*"Aplicar Transactional Outbox en al menos una publicación crítica"*), solo `servicio-a` implementa tabla Outbox. `servicio-b` y `servicio-c` publican sus eventos en modo *best-effort* tras confirmar su BD local. Por ello, si RabbitMQ cae justo antes de que `servicio-c` publique `pago.procesado` (como sucede en P08), el pedido en A y el pago en C quedan confirmados, el Outbox de A se recupera al volver RabbitMQ, pero el evento `pago.procesado` se pierde y la reserva en B permanece en estado `ACTIVA`. Para garantizar convergencia total ante caídas del broker también en pagos, `servicio-c` necesitaría su propia tabla Outbox + relay.
- **Compensación fallida:** Si `servicio-b` no responde durante la compensación de un pago rechazado/fallido, `servicio-a` marca el pedido `CANCELADO` y persiste `compensacion.fallida` en `outbox_eventos`; la reconciliación posterior de esa reserva queda fuera de automatización (requiere intervención operativa o job de reconciliación).
- **Pagos simulados:** Las reglas de aprobación/rechazo de tarjeta en Go son simuladas con fines académicos y no se conectan a ninguna pasarela real.
- **Infraestructura acotada:** Se utiliza una única instancia de PostgreSQL (con tres bases lógicas independientes) y Docker Compose sin Kubernetes, Kafka, Redis ni Circuit Breaker completo.

---

## 6. Configuración de entorno (`.env.example`)

Copie `.env.example` a `.env` antes de levantar Docker Compose y ajuste las contraseñas locales. Nunca suba el archivo `.env` al repositorio.

| Variable | Ejemplo en `.env.example` | Servicios que la usan | Propósito |
|---|---|---|---|
| `POSTGRES_USER` | `tricore` | `postgres`, `servicio-a`, `servicio-b`, `servicio-c`, scripts | Usuario de PostgreSQL |
| `POSTGRES_PASSWORD` | `cambia_esta_clave` | `postgres`, `servicio-a`, `servicio-b`, `servicio-c` | Contraseña de PostgreSQL (sustituir localmente) |
| `RABBITMQ_USER` | `tricore` | `rabbitmq`, `servicio-a`, `servicio-b`, `servicio-c`, scripts | Usuario AMQP y Management UI |
| `RABBITMQ_PASSWORD` | `cambia_esta_clave` | `rabbitmq`, `servicio-a`, `servicio-b`, `servicio-c`, scripts | Contraseña AMQP y Management UI (sustituir localmente) |
| `GRPC_TIMEOUT_MS` | `4000` | `servicio-a`, `p10_go_indisponible.sh` | Deadline en milisegundos para la llamada gRPC Java → Go |
| `STOCK_MINIMO_ALERTA` | `5` | `servicio-b` | Umbral mínimo de stock para emitir `inventario.stock_bajo` |

---

## 7. Despliegue con Docker Compose y verificación rápida

### Requisitos

- Docker Desktop (o Docker Engine + Docker Compose v2)
- Git y Bash (Git Bash o WSL en Windows)
- Python 3 (para parseo JSON en scripts; `pika` local es opcional porque `common.sh` ejecuta `publish_event.py` dentro de `servicio-b` si falta localmente)

### Arranque del sistema

```bash
cp .env.example .env
# Si existía un volumen anterior de RabbitMQ con saga.dlx tipo direct, limpiar volúmenes:
docker compose down -v
docker compose up --build -d
docker compose ps
```

### Verificación rápida (REST, gRPC, RabbitMQ y trazabilidad)

1. **Salud de servicios y API REST:**
   ```bash
   curl -sS http://localhost:8080/b/health
   curl -sS http://localhost:8082/health
   curl -i  http://localhost:8081/api/pedidos/00000000-0000-0000-0000-000000000000   # debe devolver 404
   curl -sS http://localhost:8080/b/inventario
   ```
   También puede importar [`postman_collection.json`](postman_collection.json) en Postman o Bruno (variable `gateway = http://localhost:8080`).

2. **Ejemplo de pedido exitoso vía Gateway:**
   ```bash
   curl -sS -X POST http://localhost:8080/api/pedidos \
     -H "Content-Type: application/json" \
     -d '{
       "clienteId": "cli-001",
       "items": [{"sku": "SKU-001", "cantidad": 2}],
       "pago": {"montoCentavos": 2599, "moneda": "USD", "tarjeta": "4111111111111111", "titular": "Cliente Prueba"}
     }'
   ```

3. **Verificación directa de gRPC (`grpcurl` dentro de la red de Compose):**
   ```bash
   NET=$(docker inspect tricore-servicio-c --format '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' | head -1)

   # Describir el servicio publicado por reflexión
   docker run --rm --network "$NET" fullstorydev/grpcurl:latest \
     -plaintext servicio-c:50051 describe tricore.pagos.PagoService

   # Invocación aprobada
   docker run --rm --network "$NET" fullstorydev/grpcurl:latest \
     -plaintext -d '{"pedido_id":"11111111-1111-1111-1111-111111111111","evento_id":"22222222-2222-2222-2222-222222222222","monto_centavos":5000,"moneda":"USD","tarjeta":"4111111111111111","titular":"Prueba gRPC"}' \
     servicio-c:50051 tricore.pagos.PagoService/ProcesarPago
   ```

4. **Verificación de RabbitMQ (Management UI y CLI):**
   - Interfaz web: `http://localhost:15672` (credenciales de `.env`).
   - Comandos CLI:
     ```bash
     docker compose exec rabbitmq rabbitmqctl list_exchanges name type
     docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers
     docker compose exec rabbitmq rabbitmqctl list_bindings source_name destination_name routing_key
     ```
   - Confirmar que `saga.dlx` aparece con tipo `topic` y que `saga.dlq` está enlazada con `#`.

5. **Trazabilidad en logs (`eventId` y `correlacionId`):**
   ```bash
   docker compose logs --tail=50 servicio-a servicio-b servicio-c | grep -E "correlacionId|eventId"
   ```

---

## 8. Procedimientos de recuperación operativa

| Incidente | Diagnóstico | Procedimiento de recuperación |
|---|---|---|
| **Caída de un consumidor (`servicio-c` o `servicio-b`)** | Verificar `docker compose ps` y mensajes acumulados con `rabbitmqctl list_queues name messages`. | Ejecutar `docker compose start servicio-c` (o `servicio-b`). Los consumidores reconectan automáticamente y drenan las colas durables (`c.auditoria`, `b.pago_*`) protegiendo duplicados por `eventId`. |
| **Caída de RabbitMQ** | `outbox_eventos` acumula filas con `publicado_en IS NULL` en `servicio_a`; logs muestran errores de publicación en A, B y C. | Ejecutar `docker compose start rabbitmq`. El relay `@Scheduled` de `servicio-a` despachará los eventos pendientes y los marcará al recibir confirmación. Para reservas que hayan quedado `ACTIVA` por pérdida de `pago.procesado` durante la caída (limitación documentada de `servicio-c`), conciliar contra `servicio_c.pagos`. |
| **Indisponibilidad de Go (`servicio-c`)** | `servicio-a` registra `DEADLINE_EXCEEDED` o `UNAVAILABLE` tras `GRPC_TIMEOUT_MS` (4000 ms), compensa la reserva y marca el pedido `CANCELADO`. | Ejecutar `docker compose start servicio-c`, verificar `curl -sf http://localhost:8082/health` y reintentar nuevos pedidos por la API. |
| **Mensajes en `saga.dlq`** | Consultar `rabbitmqctl list_queues name messages` o RabbitMQ Management (`Queues -> saga.dlq -> Get messages`). | Inspeccionar payload y headers (`x-death`, `x-retry-count`). Corregir la causa raíz (datos malformados o error persistente) y republicar el evento corregido con `scripts/tools/publish_event.py` o purgar si fue descartado. |
| **`PRECONDITION_FAILED` al declarar `saga.dlx`** | Ocurre si se conserva un volumen antiguo de RabbitMQ donde `saga.dlx` era `direct` en lugar de `topic`. | Ejecutar `docker compose down -v && docker compose up --build -d` (o eliminar el exchange antiguo `saga.dlx` desde RabbitMQ Management antes de reiniciar los servicios). |

---

## 9. Pruebas experimentales obligatorias (P01–P10)

Los guiones están en [`scripts/exp/`](scripts/exp/) y el instructivo detallado de capturas y consultas SQL en [`scripts/README.md`](scripts/README.md) y [`docs/evidencias/README.md`](docs/evidencias/README.md).

> **Estado de ejecución y evidencias:** Las 10 pruebas experimentales (**P01–P10**) fueron ejecutadas en vivo sobre el entorno limpio de Docker Compose con código de salida `0` en todos los guiones. Los **82 archivos de evidencia** resultantes están archivados en `docs/evidencias/p01/`..`docs/evidencias/p10/`, junto con la verificación integral del entorno en [`docs/evidencias/entorno_verificacion.txt`](docs/evidencias/entorno_verificacion.txt) y el informe entregable compilado en [`docs/TriCore_Saga_Entrega.pdf`](docs/TriCore_Saga_Entrega.pdf).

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

| Prueba | Escenario | Script | Directorio de evidencia | Resultado esperado |
|---|---|---|---|---|
| **P01** | Flujo distribuido exitoso | [`p01_flujo_exitoso.sh`](scripts/exp/p01_flujo_exitoso.sh) | [`docs/evidencias/p01/`](docs/evidencias/README.md) | Pedido `CONFIRMADO`, reserva `CONFIRMADA`, pago `APROBADO` y auditoría correlacionada. |
| **P02** | Consumidor fuera de servicio | [`p02_consumidor_fuera.sh`](scripts/exp/p02_consumidor_fuera.sh) | [`docs/evidencias/p02/`](docs/evidencias/README.md) | Mensajes acumulados en `c.auditoria` con `servicio-c` detenido y procesados tras reinicio. |
| **P03** | Recuperación y consistencia eventual | [`p03_recuperacion.sh`](scripts/exp/p03_recuperacion.sh) | [`docs/evidencias/p03/`](docs/evidencias/README.md) | Pedido de P02 en `CANCELADO` con reserva `LIBERADA`; nuevo pedido en `CONFIRMADO`. |
| **P04** | Entrega duplicada | [`p04_duplicado.sh`](scripts/exp/p04_duplicado.sh) | [`docs/evidencias/p04/`](docs/evidencias/README.md) | 2 copias con el mismo `eventId` único generan exactamente 1 efecto `REENTREGA_MANUAL` y 1 fila en `eventos_procesados`. |
| **P05** | Error transitorio en consumo | [`p05_fallo_transitorio.sh`](scripts/exp/p05_fallo_transitorio.sh) | [`docs/evidencias/p05/`](docs/evidencias/README.md) | `x-simular-fallos=2` ejecuta 2 reintentos y completa con 1 único efecto de negocio. |
| **P06** | Mensaje no procesable (DLQ) | [`p06_no_procesable.sh`](scripts/exp/p06_no_procesable.sh) | [`docs/evidencias/p06/`](docs/evidencias/README.md) | `x-simular-fallos=99` agota 3 reintentos, enruta a `saga.dlq`, no crea efecto y un evento sano posterior se procesa. |
| **P07** | Saga y compensación | [`p07_saga_compensacion.sh`](scripts/exp/p07_saga_compensacion.sh) | [`docs/evidencias/p07/`](docs/evidencias/README.md) | Pago `RECHAZADO` (tarjeta `400000000000...`), reserva `LIBERADA`, pedido `CANCELADO` y stock restaurado. |
| **P08** | Caída del broker / Outbox | [`p08_outbox.sh`](scripts/exp/p08_outbox.sh) | [`docs/evidencias/p08/`](docs/evidencias/README.md) | Outbox en A persiste con `publicado_en IS NULL`, despacha al volver RabbitMQ sin duplicar pagos (documentando límite de `servicio-c`). |
| **P09** | Interoperabilidad gRPC Java → Go | [`p09_grpc.sh`](scripts/exp/p09_grpc.sh) | [`docs/evidencias/p09/`](docs/evidencias/README.md) | `grpcurl` verifica contrato y respuestas directa aprobada/rechazada; flujo real Java → Go confirma el pedido. |
| **P10** | Indisponibilidad del servicio Go | [`p10_go_indisponible.sh`](scripts/exp/p10_go_indisponible.sh) | [`docs/evidencias/p10/`](docs/evidencias/README.md) | Error `DEADLINE_EXCEEDED`/`UNAVAILABLE`, compensación sin éxito falso y recuperación con nuevo pedido `CONFIRMADO`. |

---

## 10. Estructura del repositorio

```text
├── docker-compose.yml              # PostgreSQL, RabbitMQ, Eureka, Gateway, servicios A/B/C
├── .env.example                    # Variables de entorno de ejemplo (sin credenciales reales)
├── proto/pago.proto                # Contrato gRPC fuente (copias sincronizadas en A y C)
├── postman_collection.json         # Colección HTTP para pruebas manuales
├── arquitectura.html               # Vista interactiva de arquitectura y mensajería
├── Tabla resumida P01_P10.html     # Resumen previo de corrida P01-P10
├── TriCore_Saga.pdf                # Enunciado original del reto técnico (referencia)
├── docs/
│   ├── TriCore_Saga_Entrega.tex    # Fuente LaTeX del informe entregable (sección 07.1)
│   ├── TriCore_Saga_Entrega.pdf    # Documento PDF entregable del equipo (compilado con Tectonic)
│   └── evidencias/
│       ├── README.md               # Guía del directorio versionado de evidencias P01-P10
│       ├── entorno_verificacion.txt # Verificación de entorno limpio (Docker, salud, RabbitMQ)
│       └── p01/..p10/              # 82 archivos de evidencia verificada de P01-P10
├── infra/postgres/init.sql         # Creación de bases lógicas servicio_a, servicio_b, servicio_c
├── servicio-a/                     # Java 21 / Spring Boot (orquestador + Eureka + Gateway)
├── servicio-b/                     # Python 3 / FastAPI (inventario, reservas y consumidores AMQP)
├── servicio-c/                     # Go (servidor gRPC PagoService y auditoría AMQP)
└── scripts/
    ├── README.md                   # Instructivo de pruebas y capturas P01-P10
    ├── lib/common.sh               # Funciones compartidas para scripts P01-P10
    ├── exp/p01..p10_*.sh           # Guiones de las 10 pruebas experimentales
    └── tools/publish_event.py      # Publicador manual AMQP para P04-P06
```

---

## 11. Contribuciones del equipo y video

### Video de demostración (5 a 8 minutos)

- **Enlace YouTube (público o no listado):** `[Pendiente: insertar enlace público o no listado de YouTube]`

### Tabla de contribuciones

| Integrante | Usuario GitHub | Responsabilidades principales | Commits / PRs verificables | Tramo del video |
|---|---|---|---|---|
| **Jean Cedeño** | `jean920cedeno` | Arquitectura base tri-servicio (Java/Python/Go), infraestructura Docker Compose/PostgreSQL/RabbitMQ, guiones experimentales iniciales y vistas HTML (`arquitectura.html`, `Tabla resumida P01_P10.html`). | `49725ee`, `210f585`, `c3c84e7`, `c031fd8`, `bcc3f98`, `522b7bc` (`jean920cedeno/TriCore_Saga`) | `[Pendiente]` |
| **Damian Torres** | `DevTorres404` | Especificación OpenSpec, alineación de puerto `8081`, migración `saga.dlx` a `topic`, *publisher confirms* y Outbox confirmado, transacciones cortas de la Saga (`TransactionTemplate`), idempotencia atómica, corrección gRPC `NettyChannelBuilder`/DNS TTL y verificación en vivo P01–P10. | `82c5af9`, `6fa3fd0`, commit de verificación en vivo (`[PR pendiente de merge]`) | `[Pendiente]` |
| **Melanie Tomalá** | `MelanieTomala` | Corrección de scripts P01–P10 (`crear_pedido`, UUID parametrizado en P04, `MSYS_NO_PATHCONV`), documentación completa (`README.md`, `docs/evidencias/README.md`) e informe técnico final. | `a853b83` (`[PR pendiente de merge]`) | `[Pendiente]` |

> **Nota sobre trazabilidad Git:** Los commits `49725ee`–`522b7bc` se encuentran en la rama principal del repositorio `jean920cedeno/TriCore_Saga` (algunos realizados con configuración local genérica `Usuario <usuario@local>`). Los commits de `DevTorres404` (`82c5af9`, `6fa3fd0` y verificación en vivo) y `MelanieTomala` (`a853b83`) están listos para integrarse mediante Pull Request en `jean920cedeno/TriCore_Saga` antes del envío final.
