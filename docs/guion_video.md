# Guion de Video (Presentador Único) — TriCore Saga (Grupo 6)

- **Presentador:** Jean Cedeño (`jean920cedeno`), en representación del **Grupo 6** (Jean Cedeño, Damian Torres y Melanie Tomalá).
- **Duración objetivo:** ~7 minutos (dentro del rango obligatorio de 5 a 8 minutos).
- **Formato de entrega en YouTube:** Público o no listado (nunca privado).

---

## Preparación previa antes de grabar

1. Tener el stack levantado y saludable:
   ```bash
   docker compose ps
   curl -s http://localhost:8080/b/health
   curl -s http://localhost:8082/health
   ```
2. Abrir en pestañas listas:
   - Terminal (Git Bash / WSL) ubicada en la raíz del repositorio `TriCore_Saga`.
   - Navegador con Eureka (`http://localhost:8761`) y RabbitMQ Management (`http://localhost:15672`).
   - Archivo `proto/pago.proto` y diagrama de arquitectura (`README.md` / `docs/TriCore_Saga_Entrega.pdf`).

---

## Parte 1 (`0:00 – 1:15`) — Presentación del Grupo 6, Dominio y Arquitectura Políglota

### En pantalla
- Portada de `docs/TriCore_Saga_Entrega.pdf`, diagrama de arquitectura y estado de contenedores (`docker compose ps`) + Eureka (`http://localhost:8761`).

### Comandos en vivo
```bash
docker compose ps
```

### Guion hablado
> "Buenas tardes, somos el **Grupo 6** de Aplicaciones Distribuidas de la UPSE, integrado por **Damian Torres**, **Melanie Tomalá** y quien les habla, **Jean Cedeño**. Presentamos **TriCore Saga**, un sistema distribuido políglota orientado a eventos para el dominio de comercio electrónico que integra **Java con Spring Boot**, **Python con FastAPI** y **Go con gRPC** sobre **PostgreSQL** y **RabbitMQ**.
>
> Como vemos en el diagrama de arquitectura, cada microservicio protege estrictamente su propia base de datos lógica (`servicio_a`, `servicio_b` y `servicio_c`) sin lecturas ni escrituras cruzadas:
> - El cliente entra por **Spring Cloud Gateway** en el puerto `8080`, descubierto mediante **Eureka**, hacia **Servicio A** en Java (`:8081`), que actúa como orquestador de la Saga y dueño de los pedidos y de la tabla `outbox_eventos`.
> - **Servicio B** en Python/FastAPI (`:8000`) es la autoridad de inventario y reservas, y consume eventos de pago desde RabbitMQ.
> - **Servicio C** en Go (`:50051` gRPC y `:8082` HTTP) procesa los pagos mediante contrato `proto/pago.proto`, publica resultados de pago y audita los eventos del sistema en la cola `c.auditoria`.
> - Todos los eventos de negocio circulan por el exchange `saga.events` (`topic`) en RabbitMQ con *publisher confirms* activos, colas durables, reintentos acotados y Dead-Letter Queue (`saga.dlq`) bajo `saga.dlx` (`topic`)."

---

## Parte 2 (`1:15 – 3:15`) — Flujo Exitoso (`P01`), REST Java → Python y gRPC Java → Go (`P09`)

### En pantalla
- Archivo `proto/pago.proto` brevemente, luego terminal ejecutando `p01_flujo_exitoso.sh` y `p09_grpc.sh`.

### Comandos en vivo
```bash
bash scripts/exp/p01_flujo_exitoso.sh
bash scripts/exp/p09_grpc.sh
```

### Guion hablado
> "Pasamos ahora a la demostración en vivo. Ejecutamos primero **P01 (flujo distribuido exitoso)** y **P09 (interoperabilidad gRPC Java → Go)**.
>
> En **P01**, al enviar `POST /api/pedidos`, Servicio A persiste el pedido en `PENDIENTE` junto con el evento `pedido.creado` en su Outbox; luego invoca de forma síncrona por **REST** a Servicio B (`POST /reservas`) para descontar y bloquear el inventario, transiciona el pedido a `RESERVADO` en una transacción local corta y llama por **gRPC unary** (con contrato `PagoService.ProcesarPago` y deadline de `4000 ms`) a Servicio C en Go. Con el pago aprobado, Java confirma el pedido y encola `pedido.confirmado`. En la salida vemos el pedido `CONFIRMADO`, la reserva en Python `CONFIRMADA`, el pago en Go `APROBADO` (`2599` centavos) y los tres eventos correlacionados registrados en la tabla `auditoria` de Go con el mismo `correlacionId`.
>
> En **P09**, verificamos además la interoperabilidad directa mediante `grpcurl` por reflexión sobre `PagoService`: Go responde `APROBADO` para tarjetas válidas y `RECHAZADO` para la tarjeta de rechazo, y confirmamos que Java interpreta correctamente esa respuesta tipada en un flujo real de negocio."

---

## Parte 3 (`3:15 – 5:45`) — Resiliencia: Compensación Saga (`P07`), Fallo de Go (`P10`), Outbox (`P08`) y DLQ (`P06`)

### En pantalla
- Terminal ejecutando `p07_saga_compensacion.sh`, `p10_go_indisponible.sh` y `p06_no_procesable.sh`, más pestaña de RabbitMQ Management (`http://localhost:15672` → Queues → `saga.dlq`).

### Comandos en vivo
```bash
bash scripts/exp/p07_saga_compensacion.sh
bash scripts/exp/p10_go_indisponible.sh
bash scripts/exp/p06_no_procesable.sh
```

### Guion hablado
> "Ahora demostramos cómo responde la arquitectura ante fallos parciales.
>
> Primero, en **P07 (Saga y compensación)** enviamos un pedido con la tarjeta de rechazo (`4000...`). Python ya había reservado inventario, pero Go rechaza el pago (`TARJETA_RECHAZADA`). El orquestador en Java ejecuta inmediatamente la compensación real llamando a `POST /reservas/{id}/liberar` —protegida en Python con bloqueo `SELECT ... FOR UPDATE` para evitar doble reposición concurrente— y marca el pedido como `CANCELADO`. Como comprobamos en la base de datos, la reserva queda `LIBERADA`, el pago `RECHAZADO` y el stock en `SKU-003` regresa exactamente de `100` a `100`.
>
> Segundo, en **P10 (indisponibilidad del servicio Go)** detenemos el contenedor `servicio-c`. Al crear un pedido, Java agota su deadline gRPC de `4000 ms` (`DEADLINE_EXCEEDED` alrededor de `4254 ms`), dispara la compensación de la reserva y marca el pedido `CANCELADO` sin devolver éxito falso. Al reiniciar `servicio-c`, su `/health` responde OK y un nuevo pedido de recuperación cierra `CONFIRMADO` en ~21 milisegundos gracias al `CONNECT_TIMEOUT_MILLIS` acotado y al `resetConnectBackoff()` configurados en `PagoGrpcClient`. Esto se complementa con **P08**, donde al detener RabbitMQ los eventos de Java quedan pendientes en `outbox_eventos` y se despachan al volver el broker solo tras recibir el ACK de confirmación.
>
> Por último, en **P06 (mensaje no procesable y DLQ)** publicamos un evento con `x-simular-fallos=99`. El consumidor en Python agota su límite de `3` reintentos dirigidos sobre su propia cola usando `x-retry-count` —sin provocar bucles infinitos ni contaminar `c.auditoria`— y ejecuta `basic_nack` con `requeue=False`. En RabbitMQ Management observamos que `saga.dlq` pasa de `0` a `1` mensaje mientras el evento sano posterior se procesa normalmente, completando también lo validado en **P02–P05** sobre retención en cola, convergencia e idempotencia por `eventId`."

---

## Parte 4 (`5:45 – 7:00`) — Conclusiones Técnicas, Limitaciones y Cierre

### En pantalla
- Vista rápida de `docs/evidencias/` y `README.md` (o lámina final de conclusiones).

### Comandos en vivo
```bash
ls docs/evidencias/
```

### Guion hablado
> "Para cerrar, resumimos los aprendizajes técnicos del **Grupo 6**. Durante la implementación y validación en vivo corregimos fallos reales de sistemas distribuidos: la desalineación de puerto `8081` en `servicio-a`, un Dead-Letter Exchange `saga.dlx` que impedía enrutar fallos de Java y Go hacia `saga.dlq`, publicaciones sin *publisher confirms* reales, transacciones largas `@Transactional` que ocultaban estados intermedios de la Saga, condiciones de carrera al liberar stock y la retención de conexiones muertas en gRPC tras reiniciar Go.
>
> También documentamos con honestidad las limitaciones actuales: al implementar el patrón Transactional Outbox únicamente en el orquestador (`servicio-a`), una caída del broker exactamente cuando `servicio-c` emite `pago.procesado` —como se observó en **P08**— pierde ese evento y deja la reserva `ACTIVA` hasta conciliación manual; además, las validaciones de pago son simuladas de forma determinista.
>
> Las diez pruebas obligatorias (**P01–P10**) ejecutaron con código de salida `0` y sus **82 archivos de evidencia** reproducible están archivados en `docs/evidencias/` junto con la documentación completa en `README.md` y el informe en `docs/TriCore_Saga_Entrega.pdf`. Muchas gracias."

*(Fin del video — ~7:00 min.)*
