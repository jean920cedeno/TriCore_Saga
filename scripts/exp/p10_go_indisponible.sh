#!/usr/bin/env bash
# P10 - Go indisponible: error gRPC tratado, compensación y recuperación.
source "$(dirname "$0")/../lib/common.sh"

log "=== P10: detener Go y comprobar deadline/error y recuperación ==="
SERVICIO_C_DETENIDO=0
restaurar_servicio_c() {
    if ((SERVICIO_C_DETENIDO == 1)); then
        docker compose start servicio-c >/dev/null 2>&1 || true
    fi
}
trap restaurar_servicio_c EXIT

STOCK_001_BEFORE="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_b -Atc "SELECT stock FROM inventario WHERE sku='SKU-001';" | tr -d '\r')"
STOCK_002_BEFORE="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_b -Atc "SELECT stock FROM inventario WHERE sku='SKU-002';" | tr -d '\r')"
LOG_START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

docker compose stop servicio-c
SERVICIO_C_DETENIDO=1
log "servicio-c (Go) detenido. Deadline gRPC: ${GRPC_TIMEOUT_MS:-4000}ms."
INI="$(date +%s%N)"
crear_pedido "p10" "$(pedido_ok)" > "$RESULTS_DIR/p10_crear.json"
FIN="$(date +%s%N)"
ELAPSED="$(( (FIN - INI) / 1000000 ))"
cat "$RESULTS_DIR/p10_crear.json"; echo
echo "$ELAPSED" | tee "$RESULTS_DIR/p10_tiempo_ms.txt"
PID="$(pedido_id_de "$RESULTS_DIR/p10_crear.json")"

esperar 2
PEDIDO_JSON="$(consultar_pedido "$PID")"
printf '%s\n' "$PEDIDO_JSON" | tee "$RESULTS_DIR/p10_pedido.txt"
PEDIDO_ESTADO="$(printf '%s' "$PEDIDO_JSON" | python3 -c 'import json,sys;print(json.load(sys.stdin)["estado"])' 2>/dev/null || printf '%s' "$PEDIDO_JSON" | python -c 'import json,sys;print(json.load(sys.stdin)["estado"])')"
RESERVA_ESTADO="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_b -Atc "SELECT estado FROM reservas WHERE pedido_id='$PID' ORDER BY creado_en DESC LIMIT 1;" | tr -d '\r')"
PAGO_COUNT="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_c -Atc "SELECT count(*) FROM pagos WHERE pedido_id='$PID';" | tr -d '\r')"
consultar_reserva "$PID" | tee "$RESULTS_DIR/p10_reserva.txt"
psql_db servicio_b "SELECT id, estado FROM reservas WHERE pedido_id='$PID' ORDER BY creado_en DESC LIMIT 1;" \
    | tee "$RESULTS_DIR/p10_reserva_db.txt"
psql_db servicio_c "SELECT count(*) AS pagos_persistidos FROM pagos WHERE pedido_id='$PID';" \
    | tee "$RESULTS_DIR/p10_pago_ausente.txt"
[[ "$PEDIDO_ESTADO" == "CANCELADO" ]]
[[ "$RESERVA_ESTADO" == "LIBERADA" ]]
[[ "$PAGO_COUNT" == "0" ]]
STOCK_001_AFTER_COMP="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_b -Atc "SELECT stock FROM inventario WHERE sku='SKU-001';" | tr -d '\r')"
STOCK_002_AFTER_COMP="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_b -Atc "SELECT stock FROM inventario WHERE sku='SKU-002';" | tr -d '\r')"
[[ "$STOCK_001_BEFORE" == "$STOCK_001_AFTER_COMP" ]]
[[ "$STOCK_002_BEFORE" == "$STOCK_002_AFTER_COMP" ]]
psql_db servicio_b "SELECT sku, stock FROM inventario WHERE sku IN ('SKU-001','SKU-002') ORDER BY sku;" \
    | tee "$RESULTS_DIR/p10_stock_compensacion.txt"

docker compose logs --since="$LOG_START" --no-color servicio-a \
    | grep "$PID" \
    | tee "$RESULTS_DIR/p10_error_java.txt"
GRPC_ERROR="$(grep -oE 'code=[A-Z_]+' "$RESULTS_DIR/p10_error_java.txt" | head -1 | cut -d= -f2)"
[[ "$GRPC_ERROR" == "DEADLINE_EXCEEDED" || "$GRPC_ERROR" == "UNAVAILABLE" ]]

log "Reiniciando servicio-c y esperando el endpoint de salud..."
docker compose start servicio-c
SERVICIO_C_DETENIDO=0
HEALTHY=0
for _ in $(seq 1 30); do
    if curl -sf http://localhost:8082/health >/dev/null 2>&1; then HEALTHY=1; break; fi
    sleep 2
done
[[ "$HEALTHY" == "1" ]]
curl -sf http://localhost:8082/health | tee "$RESULTS_DIR/p10_go_health.txt"; echo

crear_pedido "p10_rec" "$(pedido_ok)" > "$RESULTS_DIR/p10_rec_crear.json"
PID2="$(pedido_id_de "$RESULTS_DIR/p10_rec_crear.json")"
esperar 3
PEDIDO_REC_JSON="$(consultar_pedido "$PID2")"
printf '%s\n' "$PEDIDO_REC_JSON" | tee "$RESULTS_DIR/p10_recuperado.txt"
PEDIDO_REC_ESTADO="$(printf '%s' "$PEDIDO_REC_JSON" | python3 -c 'import json,sys;print(json.load(sys.stdin)["estado"])' 2>/dev/null || printf '%s' "$PEDIDO_REC_JSON" | python -c 'import json,sys;print(json.load(sys.stdin)["estado"])')"
PAGO_REC_COUNT="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_c -Atc "SELECT count(*) FROM pagos WHERE pedido_id='$PID2' AND estado='APROBADO';" | tr -d '\r')"
psql_db servicio_c "SELECT id, estado FROM pagos WHERE pedido_id='$PID2';" \
    | tee "$RESULTS_DIR/p10_rec_pago.txt"
[[ "$PEDIDO_REC_ESTADO" == "CONFIRMADO" ]]
[[ "$PAGO_REC_COUNT" == "1" ]]

docker compose logs --since="$LOG_START" --no-color servicio-a \
    | grep -E "$PID|$PID2" \
    | tee "$RESULTS_DIR/p10_java_logs.txt"
{
    echo "P10 — Go detenido, error tratado y recuperación"
    echo "pedido fallido: $PID; tiempo total API: ${ELAPSED}ms; timeout gRPC configurado: ${GRPC_TIMEOUT_MS:-4000}ms"
    echo "error gRPC: $GRPC_ERROR; estado del pedido: $PEDIDO_ESTADO; reserva compensada: $RESERVA_ESTADO; pagos persistidos: $PAGO_COUNT"
    echo "stock tras compensación SKU-001: $STOCK_001_BEFORE -> $STOCK_001_AFTER_COMP"
    echo "stock tras compensación SKU-002: $STOCK_002_BEFORE -> $STOCK_002_AFTER_COMP"
    echo "Go recuperado: health OK"
    echo "pedido posterior: $PID2; estado: $PEDIDO_REC_ESTADO; pagos APROBADO: $PAGO_REC_COUNT"
    echo "Resultado: el error gRPC no produjo éxito falso; se compensó y el flujo se recuperó."
} | tee "$RESULTS_DIR/p10_evidencia.txt"

log "P10 completo. Evidencia en results/p10_*"
