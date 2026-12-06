# Archivo de evidencias experimentales (P01–P10)

Este directorio almacena las evidencias reproducibles y verificables de las diez pruebas experimentales obligatorias (`P01` a `P10`) exigidas en la sección 05 del reto técnico integrador.

El directorio `results/` en la raíz del repositorio permanece ignorado por Git (`.gitignore`) para corridas locales efímeras. Una vez ejecutada la suite completa sobre la versión endurecida del sistema, los resultados curados (salidas JSON, consultas SQL, logs relevantes y capturas de pantalla) se copian a este directorio para quedar versionados en Git y enlazados desde `README.md` y `docs/TriCore_Saga_Entrega.pdf`.

> **Estado actual:** Tras los ajustes de endurecimiento de Fases 1–4 (`saga.dlx` como exchange `topic`, puerto `8081` en `servicio-a`, *publisher confirms*, transacciones cortas en la Saga, idempotencia atómica y corrección de scripts), queda pendiente ejecutar la corrida final con Docker Desktop activo para archivar las evidencias actualizadas en `docs/evidencias/p01/`..`docs/evidencias/p10/`.

---

## Estructura de carpetas

```text
docs/evidencias/
├── README.md
├── p01/   # p01_crear.json, p01_estado.txt, p01_pagos.txt, p01_auditoria.txt, p01_reservas.txt, capturas
├── p02/   # p02_crear.json, p02_pending_antes.txt, p02_pending_despues.txt, p02_auditoria.txt, capturas
├── p03/   # p03_pedido.txt, p03_reserva.txt, p03_reserva_db.txt, p03_pago.txt, p03_ok_estado.txt, capturas
├── p04/   # p04_crear.json, p04_evento.json, p04_notificaciones.txt, p04_evento_procesado.txt, capturas
├── p05/   # p05_evento.json, p05_notificaciones.txt, p05_consumidor_logs.txt, p05_evidencia.txt, capturas
├── p06/   # p06_evento.json, p06_dlq.txt, p06_no_procesados.txt, p06_sano.txt, p06_consumidor_logs.txt, p06_evidencia.txt, capturas
├── p07/   # p07_crear.json, p07_pedido.txt, p07_reserva.txt, p07_reserva_db.txt, p07_pago.txt, p07_notificacion.txt, p07_stock.txt, p07_evidencia.txt, capturas
├── p08/   # p08_crear.json, p08_pedido_local.txt, p08_outbox_pendiente.txt, p08_outbox_despues.txt, p08_pagos.txt, p08_reserva.txt, p08_auditoria.txt, p08_logs.txt, p08_evidencia.txt, capturas
├── p09/   # p09_contrato.proto, p09_contrato_servidor.txt, p09_grpcurl_aprobado.txt, p09_grpcurl_rechazado.txt, p09_flujo.txt, p09_pago_flujo.txt, p09_java_logs.txt, p09_evidencia.txt, capturas
└── p10/   # p10_crear.json, p10_tiempo_ms.txt, p10_pedido.txt, p10_reserva.txt, p10_reserva_db.txt, p10_pago_ausente.txt, p10_stock_compensacion.txt, p10_error_java.txt, p10_go_health.txt, p10_recuperado.txt, p10_rec_pago.txt, p10_java_logs.txt, p10_evidencia.txt, capturas
```

---

## Procedimiento de ejecución y archivado

### 1. Iniciar el entorno limpio

Es necesario iniciar con volúmenes limpios la primera vez después de la migración de `saga.dlx` de `direct` a `topic` para evitar `PRECONDITION_FAILED` en RabbitMQ:

```bash
cp .env.example .env   # ajustar contraseñas de desarrollo si aún no existe .env
docker compose down -v
docker compose up --build -d
docker compose ps
```

Verificar antes de comenzar las pruebas:

```bash
curl -sS http://localhost:8080/b/health
curl -sS http://localhost:8082/health
curl -i http://localhost:8081/api/pedidos/00000000-0000-0000-0000-000000000000   # debe devolver 404
```

### 2. Ejecutar los escenarios P01–P10 en orden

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

> **Nota sobre P04:** `p04_duplicado.sh` genera un `eventId` único por ejecución (sobreescribible mediante `P04_EVENT_ID`), por lo que puede ejecutarse repetidas veces sin reiniciar PostgreSQL.

### 3. Copiar evidencias curadas desde `results/` a `docs/evidencias/`

Ejecutar desde la raíz del repositorio en Git Bash o WSL:

```bash
for n in 01 02 03 04 05 06 07 08 09 10; do
  mkdir -p "docs/evidencias/p${n}"
  cp -f results/p${n}_* "docs/evidencias/p${n}/" 2>/dev/null || true
done

# Si también se guardaron capturas manuales en results/capturas/P01..P10:
for n in 01 02 03 04 05 06 07 08 09 10; do
  if [ -d "results/capturas/P${n}" ]; then
    cp -f "results/capturas/P${n}"/* "docs/evidencias/p${n}/" 2>/dev/null || true
  fi
done
```

Antes de confirmar los archivos en Git, verifique que ninguna captura ni log contenga contraseñas reales o valores sensibles del archivo `.env`.

---

## Resumen de artefactos esperados por escenario

| Escenario | Artefactos generados por el script | Captura complementaria sugerida | Criterio de validación |
|---|---|---|---|
| **P01** | `p01_crear.json`, `p01_estado.txt`, `p01_pagos.txt`, `p01_auditoria.txt`, `p01_reservas.txt` | `P01_flujo_exitoso.png` | Pedido `CONFIRMADO`, reserva `CONFIRMADA`, pago `APROBADO` y auditoría correlacionada con el mismo `correlacionId`. |
| **P02** | `p02_crear.json`, `p02_pending_antes.txt`, `p02_pending_despues.txt`, `p02_auditoria.txt` | `P02_consumidor_pendiente.png`, `P02_consumidor_recuperado.png` | Mensajes acumulados en `c.auditoria` con `servicio-c` detenido y drenados a `0` tras reinicio. |
| **P03** | `p03_pedido.txt`, `p03_reserva.txt`, `p03_reserva_db.txt`, `p03_pago.txt`, `p03_ok_estado.txt` | `P03_consistencia.png` | Pedido de P02 en `CANCELADO` con reserva `LIBERADA` sin pago aprobado; nuevo pedido en `CONFIRMADO`. |
| **P04** | `p04_crear.json`, `p04_evento.json`, `p04_notificaciones.txt`, `p04_evento_procesado.txt` | `P04_idempotencia.png` | 2 copias del mismo `eventId` producen exactamente `1` notificación `REENTREGA_MANUAL` y `1` fila en `eventos_procesados`. |
| **P05** | `p05_evento.json`, `p05_notificaciones.txt`, `p05_consumidor_logs.txt`, `p05_evidencia.txt` | `P05_reintentos.png` | 2 fallos simulados con reintentos acotados y procesamiento exitoso final con exactamente `1` efecto. |
| **P06** | `p06_evento.json`, `p06_dlq.txt`, `p06_no_procesados.txt`, `p06_sano.txt`, `p06_consumidor_logs.txt`, `p06_evidencia.txt` | `P06_dlq.png`, `P06_sin_bloqueo.png` | Agotamiento de `MAX_REINTENTOS=3`, enrutamiento a `saga.dlq`, 0 efectos del fallido y 1 efecto del evento sano posterior. |
| **P07** | `p07_crear.json`, `p07_pedido.txt`, `p07_reserva.txt`, `p07_reserva_db.txt`, `p07_pago.txt`, `p07_notificacion.txt`, `p07_stock.txt`, `p07_evidencia.txt` | `P07_compensacion.png` | Pedido `CANCELADO`, reserva `LIBERADA`, pago `RECHAZADO`, notificación registrada y stock de `SKU-003` restaurado. |
| **P08** | `p08_crear.json`, `p08_pedido_local.txt`, `p08_outbox_pendiente.txt`, `p08_outbox_despues.txt`, `p08_pagos.txt`, `p08_reserva.txt`, `p08_auditoria.txt`, `p08_logs.txt`, `p08_evidencia.txt` | `P08_outbox_pendiente.png`, `P08_outbox_recuperado.png` | `outbox_eventos.publicado_en` nulo con RabbitMQ detenido; `0` pendientes tras reinicio y `pedido.confirmado` auditado exactamente 1 vez. |
| **P09** | `p09_contrato.proto`, `p09_contrato_servidor.txt`, `p09_grpcurl_aprobado.txt`, `p09_grpcurl_rechazado.txt`, `p09_flujo.txt`, `p09_pago_flujo.txt`, `p09_java_logs.txt`, `p09_evidencia.txt` | `P09_grpc_directo.png`, `P09_flujo_java_go.png` | `grpcurl` describe y ejecuta `ProcesarPago` (aprobado y rechazado); flujo real Java→Go confirma pedido y pago. |
| **P10** | `p10_crear.json`, `p10_tiempo_ms.txt`, `p10_pedido.txt`, `p10_reserva.txt`, `p10_reserva_db.txt`, `p10_pago_ausente.txt`, `p10_stock_compensacion.txt`, `p10_error_java.txt`, `p10_go_health.txt`, `p10_recuperado.txt`, `p10_rec_pago.txt`, `p10_java_logs.txt`, `p10_evidencia.txt` | `P10_go_indisponible.png`, `P10_recuperacion.png` | Error gRPC (`DEADLINE_EXCEEDED`/`UNAVAILABLE`) tratado con compensación sin éxito falso; nuevo pedido `CONFIRMADO` al reiniciar Go. |
