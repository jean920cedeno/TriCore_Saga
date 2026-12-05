# TriCore Saga — Más allá de REST: sistemas distribuidos orientados a eventos

Arquitectura distribuida que combina comunicación síncrona (REST y gRPC),
comunicación asíncrona (RabbitMQ) y coordinación de un proceso de negocio
(Saga con compensaciones), integrando **Java + Python + Go**.

## Dominio de negocio

**Comercio electrónico — Pedido**:

```
POST /api/pedidos
   │
   ├─(1) reserva de inventario ──REST──> Servicio B (Python/FastAPI)
   ├─(2) procesamiento de pago ───gRPC──> Servicio C (Go)
   └─(3) confirmación o compensación (liberar reserva) si el pago falla
```

- **Servicio A (Java Spring Boot)** — orquestador de la Saga. Autoridad del
  pedido. Expone `POST /api/pedidos` y `GET /api/pedidos/{id}`, llama a B por
  REST y a C por gRPC, y publica eventos vía **Outbox transaccional**.
- **Servicio B (Python/FastAPI)** — autoridad de inventario y reservas.
  Endpoints `/reservas`, `/inventario`. Consume `pago.procesado` (confirma
  reservas) y `pago.rechazado` (notifica y libera de forma idempotente).
- **Servicio C (Go)** — autoridad de pagos. Servidor gRPC `PagoService.
  ProcesarPago` (unary), persiste en PostgreSQL, publica `pago.procesado` /
  `pago.rechazado`, y consume eventos de auditoría en `c.auditoria`.

## Decisiones de diseño

| Decisión | Elección | Justificación |
|---|---|---|
| Modalidad Saga | **Orquestación** (Servicio A coordina) | El orden reserva→pago→compensación debe garantizarse; el coreógrafo centralizado lo hace explícito y auditable. |
| REST Java↔Python | `POST /reservas`, `POST /reservas/{id}/liberar` | Reserva/liberación de inventario es una operación síncrona que necesita respuesta inmediata (éxito/409). |
| gRPC Java→Go | `PagoService.ProcesarPago` (unary) | Pago requiere contrato tipado, baja latencia y deadline; se usa en el flujo real del sistema. |
| Eventos RabbitMQ | `saga.events` (topic), DLX `saga.dlx`, DLQ `saga.dlq` | Traza del proceso y notificaciones; no sustituyen las llamadas síncronas de negocio. |
| Outbox | Tabla `outbox_eventos` en servicio_a + relay `@Scheduled` | Cambio de estado + evento en la misma transacción; despacho reintentable tras caída del broker. |
| Idempotencia | `eventos_procesados` (B), `event_id` PK (C), `ON CONFLICT` (auditoría) | Protección contra duplicados (P04). |
| Reintentos/DLQ | Header `x-retry-count` (máx. 3) → `nack` → DLX | Reintentos limitados sin bucles infinitos (P05/P06). |
| Descubrimiento | Eureka para Java; DNS de Compose para B y C | B y C no se registran en Eureka (alcance permitido por el enunciado). |

## Estructura del repositorio

```
├── docker-compose.yml          # postgres, rabbitmq, eureka, gateway, 3 servicios
├── .env.example                # variables de entorno de ejemplo (sin secretos)
├── proto/pago.proto            # contrato gRPC (fuente; copias por servicio)
├── postman_collection.json     # solicitudes HTTP de apoyo
├── servicio-a/                 # Java Spring Boot (orquestador)
│   ├── src/main/java/com/tricore/pedidos/...
│   ├── eureka/                 # servidor Eureka
│   └── gateway/                # Spring Cloud Gateway
├── servicio-b/                 # Python FastAPI (inventario/reservas)
├── servicio-c/                 # Go (gRPC pagos + auditoría)
├── scripts/
│   ├── lib/common.sh           # helpers comunes
│   ├── exp/p01..p10_*.sh       # guiones de las pruebas experimentales
│   └── tools/publish_event.py  # publicador manual de eventos (P04-P06)
└── infra/postgres/init.sql     # creación de las 3 bases de datos
```

## Eventos y enrutamiento

Exchange `saga.events` (topic). Todos los eventos llevan `eventId`, `tipo`,
`fecha`, `correlacionId` (pedidoId) y `datos`.

| Routing key | Productor | Consumidor | Efecto |
|---|---|---|---|
| `pedido.creado` | A (outbox) | — (traza) | — |
| `pedido.confirmado` | A (outbox) | C (`c.auditoria`) | auditoría |
| `reserva.creada` | B | C (`c.auditoria`) | auditoría |
| `reserva.liberada` | B | C (`c.auditoria`) | auditoría |
| `inventario.stock_bajo` | B | A (`java.stock_bajo`) | persiste alerta |
| `pago.procesado` | C | B (`b.pago_procesado`) + C (`c.auditoria`) | confirma reservas / auditoría |
| `pago.rechazado` | C | B (`b.pago_rechazado`) + C (`c.auditoria`) | notificación + libera reserva / auditoría |

Colas con `x-dead-letter-exchange=saga.dlx`; la DLQ común es `saga.dlq`.

## Cómo ejecutar

Requisitos: Docker Desktop (o Docker + Compose), Git. Opcional: `grpcurl`,
`pika` en Python local para las pruebas manuales.

```bash
cp .env.example .env          # ajustar credenciales de desarrollo
docker compose up --build -d
```

Verificación rápida:

```bash
curl http://localhost:8080/b/health                       # servicio-b vía gateway
curl http://localhost:8082/health                         # servicio-c
curl http://localhost:8761                                # Eureka
docker compose logs -f servicio-a                        # orquestador
```

### Llamada de ejemplo (flujo completo)

```bash
curl -X POST http://localhost:8080/api/pedidos \
  -H "Content-Type: application/json" \
  -d '{
    "clienteId":"cli-001",
    "items":[{"sku":"SKU-001","cantidad":2}],
    "pago":{"montoCentavos":2599,"moneda":"USD",
            "tarjeta":"4111111111111111","titular":"Cliente"}
  }'
```

Tarjeta `400000000000...` → pago rechazado → compensación automática.
Cantidad mayor al stock → reserva rechazada (409) → pedido `FALLIDO`.

## Pruebas experimentales obligatorias (P01–P10)

**No se ejecutan automáticamente.** Los guiones están listos en
`scripts/exp/`; cada uno guarda evidencias en `results/`.

```bash
bash scripts/exp/p01_flujo_exitoso.sh
bash scripts/exp/p02_consumidor_fuera.sh
# ... hasta p10
```

| # | Escenario | Script | Mecanismo |
|---|---|---|---|
| P01 | Flujo distribuido exitoso | `p01_flujo_exitoso.sh` | POST pedido + consultas API/BD |
| P02 | Consumidor fuera de servicio | `p02_consumidor_fuera.sh` | `docker compose stop servicio-c` |
| P03 | Recuperación y consistencia eventual | `p03_recuperacion.sh` | estados convergentes tras P02 |
| P04 | Entrega duplicada | `p04_duplicado.sh` | `publish_event.py --copies 2` (mismo eventId) |
| P05 | Error transitorio | `p05_fallo_transitorio.sh` | header `x-simular-fallos=2` |
| P06 | Mensaje no procesable | `p06_no_procesable.sh` | `x-simular-fallos=99` → DLQ |
| P07 | Saga y compensación | `p07_saga_compensacion.sh` | tarjeta `4000...` → liberar reserva |
| P08 | Caída del broker / Outbox | `p08_outbox.sh` | `docker compose stop rabbitmq` |
| P09 | Interoperabilidad gRPC | `p09_grpc.sh` | `grpcurl` + flujo real Java→Go |
| P10 | Go indisponible | `p10_go_indisponible.sh` | `docker compose stop servicio-c` + deadline |

Ver `scripts/README.md` para el detalle de cada prueba y las consultas SQL
sugeridas, incluida la lista de capturas obligatorias P01–P10 y qué resultado
debe aparecer en cada una. Los guiones guardan logs y salidas en `results/`;
guarde las capturas manuales en `results/capturas/`. Para RabbitMQ Management,
use `http://localhost:15672`.

## Estado actual

Código fuente completo y scripts de pruebas **escritos pero no verificados en
ejecución**: la primera corrida de `docker compose up --build` puede requerir
ajustes menores (versiones de dependencias, tiempos de arranque, rutas). Las
pruebas P01–P10 están pendientes de ejecución.
