#!/usr/bin/env bash
# P01 - Flujo distribuido exitoso.
# Demuestra: llamada REST Java->Python, transiciones de saga, eventos RabbitMQ,
# llamada gRPC Java->Go y estado final coherente.
source "$(dirname "$0")/../lib/common.sh"

log "=== P01: flujo exitoso ==="
crear_pedido "p01" "$(pedido_ok)" | tee "$RESULTS_DIR/p01_crear.json"
PID=$(pedido_id_de "$RESULTS_DIR/p01_crear.json")
log "pedidoId=$PID"

esperar 3
log "Estado pedido: $(consultar_pedido "$PID")" | tee "$RESULTS_DIR/p01_estado.txt"
log "Estado reserva (servicio-b): $(consultar_reserva "$PID")" | tee -a "$RESULTS_DIR/p01_estado.txt"

log "Pagos registrados en servicio_c:"
psql_db servicio_c "SELECT id, pedido_id, estado, monto_centavos FROM pagos WHERE pedido_id='$PID';" | tee "$RESULTS_DIR/p01_pagos.txt"

log "Auditoria en servicio_c (eventos consumidos):"
psql_db servicio_c "SELECT tipo, correlacion_id FROM auditoria WHERE correlacion_id='$PID' ORDER BY recibido_en;" | tee "$RESULTS_DIR/p01_auditoria.txt"

log "Reservas en servicio_b:"
psql_db servicio_b "SELECT id, pedido_id, estado FROM reservas WHERE pedido_id='$PID';" | tee "$RESULTS_DIR/p01_reservas.txt"

log "P01 completo. Evidencia en $RESULTS_DIR/p01_*"
