# Guion Secuencial de Video — TriCore Saga (Grupo 6)

- **Duración objetivo:** ~7 minutos 15 segundos (dentro del rango obligatorio de 5 a 8 minutos).
- **Regla de participación:** Secuencial estricta — cada integrante interviene **una sola vez**, se identifica con nombre completo, explica su contribución verificable, ejecuta/muestra su demostración en vivo y cede el paso al siguiente integrante sin volver a intervenir.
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

## Bloque 1 — Jean Cedeño (`0:00 – 2:15`)

**Objetivo:** Presentación del Grupo 6, dominio, arquitectura políglota, contribución individual y demostración del flujo exitoso (`P01`) + REST Java → Python + gRPC Java → Go (`P09`).

### En pantalla
- Portada del informe o diagrama de arquitectura en `README.md`, Eureka (`:8761`), `proto/pago.proto`, terminal ejecutando `p01_flujo_exitoso.sh` y `p09_grpc.sh`.

### Comandos en vivo
```bash
docker compose ps
bash scripts/exp/p01_flujo_exitoso.sh
bash scripts/exp/p09_grpc.sh
```

### Guion hablado
> "Buenas tardes, somos el **Grupo 6** de Aplicaciones Distribuidas de la UPSE, conformado por Jean Cedeño, Damian Torres y Melanie Tomalá. Nuestro proyecto se llama **TriCore Saga**, un sistema distribuido políglota para el dominio de comercio electrónico que integra **Java con Spring Boot**, **Python con FastAPI** y **Go con gRPC** sobre **PostgreSQL** y **RabbitMQ**.
>
> Mi nombre es **Jean Cedeño** (`jean920cedeno`). Mi contribución principal fue diseñar e implementar la arquitectura base tri-servicio, la infraestructura con Docker Compose, las tres bases de datos lógicas aisladas (`servicio_a`, `servicio_b`, `servicio_c`), la configuración inicial de RabbitMQ y la base de los guiones experimentales.
>
> El flujo funciona así: el cliente entra por **Spring Cloud Gateway** en el puerto `8080`, descubierto mediante **Eureka**, hacia **Servicio A** en Java (`:8081`), que actúa como orquestador de la Saga. Primero, Servicio A llama de forma síncrona por **REST** a **Servicio B** en Python (`:8000`) para reservar inventario; luego llama por **gRPC unary** con contrato `proto/pago.proto` y deadline de 4 segundos a **Servicio C** en Go (`:50051`) para procesar el pago; y todos los eventos de dominio viajan por el exchange `saga.events` en RabbitMQ.
>
> Aquí ejecutamos **P01** y **P09** en vivo. Como vemos en la salida, `grpcurl` describe el servicio `PagoService` por reflexión y Go responde aprobando o rechazando según las reglas de negocio; y en el pedido completo el pedido queda `CONFIRMADO`, la reserva en Python queda `CONFIRMADA`, el pago en Go queda `APROBADO`, y en la tabla `auditoria` de Go aparecen los eventos correlacionados con el mismo `correlacionId`.
>
> Con esto concluyo mi participación y le doy el paso a mi compañero **Damian Torres**."

*(Jean Cedeño finaliza aquí su intervención.)*

---

## Bloque 2 — Damian Torres (`2:15 – 5:00`)

**Objetivo:** Presentación de contribución individual (Saga con transacciones cortas, Outbox con publisher confirms, `saga.dlx` `topic`, fix gRPC P10) y demostración de compensación (`P07`) + caída de Go con deadline (`P10`), mencionando el comportamiento del Outbox (`P08`).

### En pantalla
- Código clave (`PedidoService.java`, `OutboxService.java`, `PagoGrpcClient.java`) o terminal ejecutando `p07_saga_compensacion.sh` y `p10_go_indisponible.sh` (más consulta rápida de evidencia `P08`).

### Comandos en vivo
```bash
bash scripts/exp/p07_saga_compensacion.sh
bash scripts/exp/p10_go_indisponible.sh
```

### Guion hablado
> "Gracias, Jean. Mi nombre es **Damian Torres** (`DevTorres404`). Mis aportes en el repositorio se centraron en endurecer la consistencia distribuida: la especificación en OpenSpec, la alineación del puerto `8081` en `servicio-a`, la unificación del Dead-Letter Exchange `saga.dlx` como `topic`, la implementación real de *publisher confirms* en Java, Python y Go, la refactorización de la Saga con `TransactionTemplate` en transacciones locales cortas, la idempotencia atómica con bloqueo `FOR UPDATE` en inventario y la corrección de reconexión gRPC con `NettyChannelBuilder` y TTL DNS.
>
> Ahora demostramos qué pasa cuando el proceso falla después de haber reservado stock. En **P07**, enviamos una tarjeta de rechazo (`4000...`): Java ya había reservado en Python, pero Go devuelve pago `RECHAZADO`. Inmediatamente el orquestador ejecuta la compensación llamando a `POST /reservas/{id}/liberar` y persistiendo `reserva.liberada`. En pantalla verificamos que el pedido queda `CANCELADO`, la reserva `LIBERADA`, el pago `RECHAZADO` y el stock en `SKU-003` regresa exactamente a su valor inicial (`100 -> 100`).
>
> Y en **P10**, detenemos el contenedor de Go (`servicio-c`). Al crear un pedido, el cliente gRPC de Java respeta el deadline de `4000 ms`, lanza `DEADLINE_EXCEEDED` alrededor de los `4.2 segundos`, compensa el inventario reservado y deja el pedido en `CANCELADO` sin devolver éxito falso. Inmediatamente reiniciamos Go; gracias al `CONNECT_TIMEOUT_MILLIS` acotado y al `resetConnectBackoff()` que corregimos en `PagoGrpcClient`, el siguiente pedido se recupera en ~21 milisegundos y cierra `CONFIRMADO`. Asimismo, en **P08** validamos el **Transactional Outbox** deteniendo RabbitMQ: los eventos quedan en `outbox_eventos` y se despachan al volver el broker solo tras recibir el ACK de confirmación.
>
> Con esto termino mi parte y doy paso a mi compañera **Melanie Tomalá**."

*(Damian Torres finaliza aquí su intervención.)*

---

## Bloque 3 — Melanie Tomalá (`5:00 – 7:15`)

**Objetivo:** Presentación de contribución individual (scripts `P01–P10`, documentación técnica y entregable), demostración en vivo de fallo permanente y DLQ (`P06` + `saga.dlq` en RabbitMQ Management), mención a idempotencia/recuperación (`P02–P05`) y cierre técnico del Grupo 6.

### En pantalla
- Terminal ejecutando `p06_no_procesable.sh`, pestaña de RabbitMQ Management (`http://localhost:15672` → Queues → `saga.dlq`), y vista rápida de `docs/evidencias/` y `README.md`.

### Comandos en vivo
```bash
bash scripts/exp/p06_no_procesable.sh
ls docs/evidencias/
```

### Guion hablado
> "Gracias, Damian. Mi nombre es **Melanie Tomalá** (`MelanieTomala`). Mi aporte se enfocó en corregir y estabilizar los guiones experimentales `P01–P10` —eliminando colisiones de archivos JSON en `crear_pedido`, parametrizando UUID únicos por corrida en `P04` y asegurando compatibilidad en Windows Git Bash—, además de redactar la documentación completa en `README.md`, la guía de archivado de evidencias y el informe técnico final en LaTeX.
>
> Para demostrar la resiliencia de la mensajería, ejecutamos **P06 (mensaje no procesable)**. Publicamos un evento con el header `x-simular-fallos=99`. El consumidor en Python intenta procesarlo hasta el límite configurado de `3` reintentos dirigidos sobre su propia cola usando `x-retry-count` —evitando bucles infinitos y sin contaminar `c.auditoria`— y al agotar los intentos envía `basic_nack` con `requeue=False`. Como vemos en RabbitMQ Management, `saga.dlq` sube de `0` a `1` mensaje mientras el evento sano posterior se procesa normalmente con `1` efecto. Esto complementa las pruebas **P02–P05**, donde validamos retención en cola, convergencia tras reiniciar consumidores e idempotencia por `eventId` en PostgreSQL.
>
> Para concluir como **Grupo 6**: durante el desarrollo superamos fallos reales de sistemas distribuidos como un `saga.dlx` mal configurado para `servicio-a` y `servicio-c`, confirmaciones faltantes en el Outbox, transacciones largas que ocultaban estados intermedios y retención de conexiones muertas en gRPC. También documentamos con transparencia la limitación observada en **P08**: al no tener un Outbox propio en `servicio-c`, una caída simultánea del broker pierde `pago.procesado` dejando la reserva `ACTIVA` hasta conciliación manual. Todas las evidencias reproducibles de `P01` a `P10` (82 archivos) están archivadas en `docs/evidencias/` del repositorio. Muchas gracias."

*(Fin del video — ~7:15 min.)*
