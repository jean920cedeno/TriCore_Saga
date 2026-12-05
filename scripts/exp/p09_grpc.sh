#!/usr/bin/env bash
# P09 - Interoperabilidad gRPC.
# Ejecuta una llamada real Java->Go dentro del flujo (ya cubierta por P01) y
# ademas llama directamente al servidor Go con grpcurl para verificar el
# contrato .proto, la respuesta y el manejo de errores.
source "$(dirname "$0")/../lib/common.sh"

log "=== P09: llamada gRPC Java-Go ==="

# 1) Llamada directa al servicio Go con grpcurl (vía contenedor en la red compose).
NET=$(docker network ls --format '{{.Name}}' | grep -i tricore | head -1)
[ -z "$NET" ] && NET=$(docker inspect tricore-servicio-c --format '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' | head -1)
log "Red docker: $NET"

docker run --rm --network "$NET" fullstorydev/grpcurl:latest \
    -plaintext -d '{
        "pedido_id":"99999999-8888-7777-6666-555555555555",
        "evento_id":"99999999-8888-7777-6666-555555555555",
        "monto_centavos":5000,
        "moneda":"USD",
        "tarjeta":"4111111111111111",
        "titular":"Prueba gRPC"
    }' servicio-c:50051 tricore.pagos.PagoService/ProcesarPago \
    | tee "$RESULTS_DIR/p09_grpcurl_aprobado.txt"

# 2) Caso de rechazo por contrato de negocio.
docker run --rm --network "$NET" fullstorydev/grpcurl:latest \
    -plaintext -d '{
        "pedido_id":"99999999-8888-7777-6666-555555555554",
        "evento_id":"99999999-8888-7777-6666-555555555554",
        "monto_centavos":5000,
        "moneda":"USD",
        "tarjeta":"4000000000000002",
        "titular":"Prueba gRPC rechazo"
    }' servicio-c:50051 tricore.pagos.PagoService/ProcesarPago \
    | tee "$RESULTS_DIR/p09_grpcurl_rechazado.txt"

# 3) Evidencia del flujo real Java->Go (pedido creado por la API).
crear_pedido "p09" "$(pedido_ok)" > "$RESULTS_DIR/p09_crear.json"
PID=$(pedido_id_de "$RESULTS_DIR/p09_crear.json")
esperar 3
log "Pedido flujo real $PID -> $(consultar_pedido "$PID")" | tee "$RESULTS_DIR/p09_flujo.txt"
psql_db servicio_c "SELECT pedido_id, estado, motivo FROM pagos WHERE pedido_id='$PID';" \
    | tee "$RESULTS_DIR/p09_pago_flujo.txt"

log "P09 completo. Evidencia en $RESULTS_DIR/p09_*"
