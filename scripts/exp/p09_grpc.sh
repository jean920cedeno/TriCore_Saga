#!/usr/bin/env bash
# P09 - Contrato gRPC, respuestas de Go y consumo real desde Java.
source "$(dirname "$0")/../lib/common.sh"

log "=== P09: contrato .proto y flujo real Java -> Go ==="
NET="$(docker inspect tricore-servicio-c --format '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' | head -1)"
[[ -n "$NET" ]]
log "Red Docker: $NET"

# Identificadores nuevos evitan colisiones con la idempotencia al repetir P09.
PEDIDO_OK="$(python3 -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || python -c 'import uuid; print(uuid.uuid4())')"
EVENTO_OK="$(python3 -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || python -c 'import uuid; print(uuid.uuid4())')"
PEDIDO_RECHAZO="$(python3 -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || python -c 'import uuid; print(uuid.uuid4())')"
EVENTO_RECHAZO="$(python3 -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || python -c 'import uuid; print(uuid.uuid4())')"

cp servicio-c/proto/pago.proto "$RESULTS_DIR/p09_contrato.proto"
cat "$RESULTS_DIR/p09_contrato.proto" | tee "$RESULTS_DIR/p09_contrato.txt"

docker run --rm --network "$NET" fullstorydev/grpcurl:latest \
    -plaintext servicio-c:50051 describe tricore.pagos.PagoService \
    | tee "$RESULTS_DIR/p09_contrato_servidor.txt"

REQ_OK="$(printf '{"pedido_id":"%s","evento_id":"%s","monto_centavos":5000,"moneda":"USD","tarjeta":"4111111111111111","titular":"Prueba gRPC"}' "$PEDIDO_OK" "$EVENTO_OK")"
docker run --rm --network "$NET" fullstorydev/grpcurl:latest \
    -plaintext -d "$REQ_OK" servicio-c:50051 tricore.pagos.PagoService/ProcesarPago \
    | tee "$RESULTS_DIR/p09_grpcurl_aprobado.txt"

REQ_RECHAZO="$(printf '{"pedido_id":"%s","evento_id":"%s","monto_centavos":5000,"moneda":"USD","tarjeta":"4000000000000002","titular":"Prueba gRPC rechazo"}' "$PEDIDO_RECHAZO" "$EVENTO_RECHAZO")"
docker run --rm --network "$NET" fullstorydev/grpcurl:latest \
    -plaintext -d "$REQ_RECHAZO" servicio-c:50051 tricore.pagos.PagoService/ProcesarPago \
    | tee "$RESULTS_DIR/p09_grpcurl_rechazado.txt"

# Pedido real: el servicio Java llama a Go, interpreta aprobado/pagoId y confirma.
crear_pedido "p09" "$(pedido_ok)" > "$RESULTS_DIR/p09_crear.json"
PID="$(pedido_id_de "$RESULTS_DIR/p09_crear.json")"
esperar 3
PEDIDO_JSON="$(consultar_pedido "$PID")"
printf '%s\n' "$PEDIDO_JSON" | tee "$RESULTS_DIR/p09_flujo.txt"
PEDIDO_ESTADO="$(printf '%s' "$PEDIDO_JSON" | python3 -c 'import json,sys;print(json.load(sys.stdin)["estado"])' 2>/dev/null || printf '%s' "$PEDIDO_JSON" | python -c 'import json,sys;print(json.load(sys.stdin)["estado"])')"
PAGO_ESTADO="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_c -Atc "SELECT estado FROM pagos WHERE pedido_id='$PID';" | tr -d '\r')"
psql_db servicio_c "SELECT id, pedido_id, estado, motivo FROM pagos WHERE pedido_id='$PID';" \
    | tee "$RESULTS_DIR/p09_pago_flujo.txt"
docker compose logs --since=2m --no-color servicio-a \
    | grep "$PID" \
    | tee "$RESULTS_DIR/p09_java_logs.txt"

[[ "$PEDIDO_ESTADO" == "CONFIRMADO" ]]
[[ "$PAGO_ESTADO" == "APROBADO" ]]
{
    echo "P09 — gRPC real Java -> Go"
    echo "Contrato: tricore.pagos.PagoService/ProcesarPago (servicio-c/proto/pago.proto)"
    echo "Respuesta Go directa aprobada: $(tr -d '\n' < "$RESULTS_DIR/p09_grpcurl_aprobado.txt")"
    echo "Respuesta Go directa rechazada: $(tr -d '\n' < "$RESULTS_DIR/p09_grpcurl_rechazado.txt")"
    echo "pedido real iniciado por Java: $PID"
    echo "estado final pedido Java: $PEDIDO_ESTADO; pago persistido por Go: $PAGO_ESTADO"
    echo "uso del resultado: Java recibió aprobado=true/pagoId y cambió el pedido a CONFIRMADO."
} | tee "$RESULTS_DIR/p09_evidencia.txt"

log "P09 completo. Evidencia en results/p09_*"
