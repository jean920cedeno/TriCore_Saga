<div align="center">

<img src="docs/banner.svg" alt="TriCore Saga: sistemas distribuidos orientados a eventos" width="100%">

<br>

![Java](https://img.shields.io/badge/Java-Spring_Boot-0c1754?style=for-the-badge)
![Python](https://img.shields.io/badge/Python-FastAPI-0c1754?style=for-the-badge)
![Go](https://img.shields.io/badge/Go-gRPC-0c1754?style=for-the-badge)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-Eventos-2545ff?style=for-the-badge)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Datos-2545ff?style=for-the-badge)
![Docker](https://img.shields.io/badge/Docker-Compose-2545ff?style=for-the-badge)

**[Arquitectura](#arquitectura)** · **[La Saga](#la-saga)** · **[Cómo ejecutar](#cómo-ejecutar)** · **[Pruebas](#pruebas-experimentales)**

</div>

Arquitectura distribuida que combina comunicación síncrona (**REST** y **gRPC**), comunicación asíncrona (**RabbitMQ**) y una **Saga con compensaciones** sobre un dominio de comercio electrónico: el pedido.

<table>
<tr>
<td width="33%" valign="top">

### Servicio A
**Java · Spring Boot**

Orquesta la Saga y es la autoridad del pedido. Publica eventos mediante **Outbox transaccional**.

</td>
<td width="33%" valign="top">

### Servicio B
**Python · FastAPI**

Autoridad de inventario y reservas. Confirma o libera según el resultado del pago.

</td>
<td width="33%" valign="top">

### Servicio C
**Go · gRPC**

Autoridad de pagos. Persiste en PostgreSQL, publica el resultado y registra la auditoría.

</td>
</tr>
</table>

## Arquitectura

```mermaid
flowchart LR
    U([Cliente]) --> G[Gateway]
    G --> A[A · Java<br>Orquestador]
    A -- REST --> B[B · Python<br>Inventario]
    A -- gRPC --> C[C · Go<br>Pagos]
    A <-. eventos .-> MQ[(RabbitMQ<br>saga.events)]
    B <-. eventos .-> MQ
    C <-. eventos .-> MQ
    MQ -. mensajes fallidos .-> DLQ[(saga.dlq)]
```

Java se descubre mediante **Eureka**. B y C se resuelven por el DNS de Docker Compose.

## La Saga

```mermaid
sequenceDiagram
    participant U as Cliente
    participant A as A (Java)
    participant B as B (Python)
    participant C as C (Go)
    U->>A: POST /api/pedidos
    A->>B: Reservar inventario (REST)
    alt Sin stock
        B-->>A: 409
        A-->>U: Pedido FALLIDO
    else Reserva creada
        B-->>A: Reserva creada
        A->>C: ProcesarPago (gRPC)
        alt Pago aprobado
            C-->>A: APROBADO
            A-->>U: Pedido CONFIRMADO
            C--)B: pago.procesado (confirma reserva)
        else Pago rechazado
            C-->>A: RECHAZADO
            A->>B: Liberar reserva (compensación)
            A-->>U: Pedido CANCELADO
        end
    end
```

*Las líneas hacia RabbitMQ se simplifican: `pago.procesado` llega de C a B a través del broker.*

## Pruebas experimentales

<div align="center">

![Cumplen](https://img.shields.io/badge/Cumplen-9-2e7d32)
![Parcial](https://img.shields.io/badge/Parcial-1-b26a00)

</div>

| Prueba | Escenario | Resultado obtenido | Evidencia | Conclusión |
|---|---|---|---|---|
| **P01** | Flujo exitoso | Pedido y reserva confirmados, pago aprobado, auditoría correlacionada | [Ver](results/capturas/P01) | ✅ Cumple |
| **P02** | Consumidor detenido | Mensajes procesados al reiniciar. La secuencia indica 2 pendientes y los contadores del guion, 1 | [Ver](results/capturas/P02) | ✅ Cumple, con discrepancia de conteo |
| **P03** | Convergencia | Pedido afectado cancelado y compensado; el nuevo, confirmado | [Ver](results/capturas/P03) | ✅ Cumple |
| **P04** | Duplicado | Dos copias del mismo evento, un solo efecto | [Ver](results/capturas/P04) | ✅ Cumple |
| **P05** | Fallo transitorio | Dos reintentos, procesamiento final y una notificación | [Ver](results/capturas/P05) | ✅ Cumple |
| **P06** | Fallo permanente | Mensaje enviado a la DLQ sin bloquear el siguiente | [Ver](results/capturas/P06) | ✅ Cumple |
| **P07** | Compensación | Pedido cancelado, reserva liberada, pago rechazado | [Ver](results/capturas/P07) | ✅ Cumple |
| **P08** | Outbox | Eventos pendientes despachados y un solo pago; la reserva quedó `ACTIVA` | [Ver](results/capturas/P08) | ⚠️ Parcial |
| **P09** | gRPC Java→Go | Contrato verificado y respuesta usada en el flujo real | [Ver](results/capturas/P09) | ✅ Cumple |
| **P10** | Go indisponible | `DEADLINE_EXCEEDED`, compensación y recuperación posterior | [Ver](results) | ✅ Cumple (resultado funcional) |

> [!WARNING]
> **Limitación conocida (P08):** `pago.procesado` no está en un outbox de `servicio-c`. Durante la caída del broker el evento se perdió y la reserva no convergió.

## Decisiones de diseño

<details>
<summary><b>Ver decisiones y justificación</b></summary>

<br>

| Decisión | Elección | Justificación |
|---|---|---|
| Modalidad Saga | **Orquestación** (A coordina) | Garantiza el orden reserva → pago → compensación y lo hace explícito y auditable |
| REST Java↔Python | `POST /reservas`, `POST /reservas/{id}/liberar` | Operación síncrona con respuesta inmediata (éxito o 409) |
| gRPC Java→Go | `PagoService.ProcesarPago` (unary) | Contrato tipado, baja latencia y deadline |
| Eventos | `saga.events` (topic), DLX `saga.dlx`, DLQ `saga.dlq` | Traza y notificaciones; no sustituyen las llamadas síncronas |
| Outbox | Tabla `outbox_eventos` en `servicio_a` y relay `@Scheduled` | Estado y evento en la misma transacción, con despacho reintentable |
| Idempotencia | `eventos_procesados` (B), `event_id` PK (C), `ON CONFLICT` (auditoría) | Protege contra duplicados |
| Reintentos y DLQ | Header `x-retry-count` (máx. 3), `nack` hacia DLX | Reintentos limitados, sin bucles infinitos |
| Descubrimiento | Eureka para Java; DNS de Compose para B y C | Alcance permitido por el enunciado |

</details>

<details>
<summary><b>Ver eventos y enrutamiento</b></summary>

<br>

Exchange `saga.events` (topic). Todos los eventos llevan `eventId`, `tipo`, `fecha`, `correlacionId` (pedidoId) y `datos`.

| Routing key | Productor | Consumidor | Efecto |
|---|---|---|---|
| `pedido.creado` | A (outbox) | — (traza) | — |
| `pedido.confirmado` | A (outbox) | C (`c.auditoria`) | Auditoría |
| `reserva.creada` | B | C (`c.auditoria`) | Auditoría |
| `reserva.liberada` | B | C (`c.auditoria`) | Auditoría |
| `inventario.stock_bajo` | B | A (`java.stock_bajo`) | Persiste alerta |
| `pago.procesado` | C | B (`b.pago_procesado`) y C (`c.auditoria`) | Confirma reservas y audita |
| `pago.rechazado` | C | B (`b.pago_rechazado`) y C (`c.auditoria`) | Notifica, libera reserva y audita |

Las colas usan `x-dead-letter-exchange=saga.dlx`. La DLQ común es `saga.dlq`.

</details>

<details>
<summary><b>Ver estructura del repositorio</b></summary>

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

</details>

## Cómo ejecutar

**Requisitos:** Docker Desktop (o Docker y Compose) y Git. Opcional: `grpcurl` y `pika` en Python local para las pruebas manuales.

```bash
cp .env.example .env          # ajustar credenciales de desarrollo
docker compose up --build -d
```

Verificación rápida:

```bash
curl http://localhost:8080/b/health      # servicio-b vía gateway
curl http://localhost:8082/health        # servicio-c
curl http://localhost:8761               # Eureka
docker compose logs -f servicio-a        # orquestador
```

RabbitMQ Management: <http://localhost:15672>

### Pedido de ejemplo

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

| Caso | Resultado |
|---|---|
| Tarjeta `400000000000...` | Pago rechazado y compensación automática |
| Cantidad mayor al stock | Reserva rechazada (409) y pedido `FALLIDO` |

La consulta de un pedido se hace con `GET /api/pedidos/{id}`.

### Reproducir las pruebas

Los guiones no se ejecutan automáticamente. Cada uno guarda logs y salidas en `results/`; las capturas manuales van en `results/capturas/`.

```bash
bash scripts/exp/p01_flujo_exitoso.sh
bash scripts/exp/p02_consumidor_fuera.sh
# ... hasta p10
```

El detalle de cada prueba y las consultas SQL sugeridas están en [`scripts/README.md`](scripts/README.md).
