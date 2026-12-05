#!/usr/bin/env bash
# P03 - Recuperacion y consistencia eventual.
# Tras la caida del consumidor (P02), verifica que los estados de negocio
# convergen al resultado esperado en los tres servicios.
source "$(dirname "$0")/../lib/common.sh"

log "=== P03: recuperacion y consistencia eventual ==="

# Estado del pedido generado en P02 (o crear uno nuevo si no existe).
if [ -f "$RESULTS_DIR/p02_crear.json" ]; then
    PID=$(pedido_id_de "$RESULTS_DIR/p02_crear.json")
else
    crear_pedido "p03" "$(pedido_ok)" > "$RESULTS_DIR/p03_crear.json"
    PID=$(pedido_id_de "$RESULTS_DIR/p03_crear.json")
fi
log "pedidoId=$PID"

log "Estado pedido (servicio-a): $(consultar_pedido "$PID")" | tee "$RESULTS_DIR/p03_pedido.txt"
log "Estado reserva (servicio-b): $(consultar_reserva "$PID")" | tee "$RESULTS_DIR/p03_reserva.txt"

log "Reserva en BD servicio_b:"
psql_db servicio_b "SELECT id, pedido_id, estado FROM reservas WHERE pedido_id='$PID';" | tee "$RESULTS_DIR/p03_reserva_db.txt"

log "Pago en BD servicio_c (esperado: ninguno o RECHAZADO, coherente con CANCELADO/FALLIDO):"
psql_db servicio_c "SELECT id, pedido_id, estado FROM pagos WHERE pedido_id='$PID';" | tee "$RESULTS_DIR/p03_pago.txt"

# Flujo nuevo exitoso para demostrar convergencia completa.
crear_pedido "p03_ok" "$(pedido_ok)" > "$RESULTS_DIR/p03_ok_crear.json"
PID2=$(pedido_id_de "$RESULTS_DIR/p03_ok_crear.json")
esperar 3
log "Segundo pedido $PID2 -> $(consultar_pedido "$PID2")"
consultar_pedido "$PID2" | tee "$RESULTS_DIR/p03_ok_estado.txt"

log "P03 completo. Evidencia en $RESULTS_DIR/p03_*"
