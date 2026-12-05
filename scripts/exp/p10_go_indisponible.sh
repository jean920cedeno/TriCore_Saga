#!/usr/bin/env bash
# P10 - Caida de Go (servicio-c).
# Detiene servicio-c, provoca la llamada gRPC, verifica deadline/error
# tratado y estado coherente, y luego la recuperacion tras reiniciar.
source "$(dirname "$0")/../lib/common.sh"

log "=== P10: servicio Go indisponible ==="

docker compose stop servicio-c
log "servicio-c detenido. Midiendo tiempo de respuesta del pedido (timeout gRPC=${GRPC_TIMEOUT_MS:-4000}ms)..."
INI=$(date +%s%N)
crear_pedido "p10" "$(pedido_ok)" > "$RESULTS_DIR/p10_crear.json"
FIN=$(date +%s%N)
ELAPSED=$(( (FIN - INI) / 1000000 ))
cat "$RESULTS_DIR/p10_crear.json"; echo
log "Tiempo total de la peticion: ${ELAPSED}ms"
echo "$ELAPSED" > "$RESULTS_DIR/p10_tiempo_ms.txt"

PID=$(pedido_id_de "$RESULTS_DIR/p10_crear.json")
log "pedidoId=$PID"
esperar 2
log "Estado pedido: $(consultar_pedido "$PID")" | tee "$RESULTS_DIR/p10_pedido.txt"
log "Estado reserva: $(consultar_reserva "$PID")" | tee "$RESULTS_DIR/p10_reserva.txt"

log "Reiniciando servicio-c..."
docker compose start servicio-c
log "Esperando a que gRPC este listo..."
for i in $(seq 1 30); do
    if curl -sf http://localhost:8082/health >/dev/null 2>&1; then
        log "servicio-c healthy tras ~$((i*2))s"; break
    fi
    sleep 2
done

crear_pedido "p10_rec" "$(pedido_ok)" > "$RESULTS_DIR/p10_rec_crear.json"
PID2=$(pedido_id_de "$RESULTS_DIR/p10_rec_crear.json")
esperar 3
log "Pedido tras recuperacion $PID2 -> $(consultar_pedido "$PID2")" | tee "$RESULTS_DIR/p10_recuperado.txt"

log "P10 completo. Evidencia en $RESULTS_DIR/p10_*"
