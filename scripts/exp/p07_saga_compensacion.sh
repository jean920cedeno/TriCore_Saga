#!/usr/bin/env bash
# P07 - Saga y compensacion.
# Fuerza el fallo del paso de pago (tarjeta 400000000000...) despues de la
# reserva confirmada y comprueba la compensacion: reserva liberada, pedido
# CANCELADO, pago RECHAZADO persistido y notificacion.
source "$(dirname "$0")/../lib/common.sh"

log "=== P07: saga y compensacion ==="
crear_pedido "p07" "$(pedido_rechazo)" > "$RESULTS_DIR/p07_crear.json"
cat "$RESULTS_DIR/p07_crear.json"; echo
PID=$(pedido_id_de "$RESULTS_DIR/p07_crear.json")
log "pedidoId=$PID"

esperar 4
log "Estado pedido: $(consultar_pedido "$PID")" | tee "$RESULTS_DIR/p07_pedido.txt"
log "Estado reserva: $(consultar_reserva "$PID")" | tee "$RESULTS_DIR/p07_reserva.txt"

log "Reserva en servicio_b (esperado LIBERADA):"
psql_db servicio_b "SELECT id, estado FROM reservas WHERE pedido_id='$PID';" | tee "$RESULTS_DIR/p07_reserva_db.txt"

log "Pago en servicio_c (esperado RECHAZADO):"
psql_db servicio_c "SELECT id, estado, motivo FROM pagos WHERE pedido_id='$PID';" | tee "$RESULTS_DIR/p07_pago.txt"

log "Notificacion de rechazo en servicio_b:"
psql_db servicio_b "SELECT tipo, detalle FROM notificaciones WHERE pedido_id='$PID';" | tee "$RESULTS_DIR/p07_notificacion.txt"

log "Stock repuesto en inventario (SKU-003 debe volver a 100):"
psql_db servicio_b "SELECT sku, stock FROM inventario WHERE sku='SKU-003';" | tee "$RESULTS_DIR/p07_stock.txt"

log "P07 completo. Evidencia en $RESULTS_DIR/p07_*"
