#!/usr/bin/env bash
# P02 - Consumidor fuera de servicio.
# Detiene servicio-c (consume c.auditoria), genera eventos, observa mensajes
# pendientes en la cola, reinicia y verifica procesamiento y convergencia.
source "$(dirname "$0")/../lib/common.sh"

log "=== P02: consumidor fuera de servicio (servicio-c / c.auditoria) ==="

docker compose stop servicio-c
log "servicio-c detenido. Generando pedido (pago fallara, se compensara)..."
crear_pedido "p02" "$(pedido_ok)" > "$RESULTS_DIR/p02_crear.json"
cat "$RESULTS_DIR/p02_crear.json"; echo
esperar 3

log "Mensajes pendientes en c.auditoria: $(cola_pending c.auditoria)"
cola_pending c.auditoria | tee "$RESULTS_DIR/p02_pending_antes.txt"

docker compose start servicio-c
log "servicio-c reiniciado. Esperando consumo..."
esperar 8
log "Mensajes pendientes en c.auditoria: $(cola_pending c.auditoria)"
cola_pending c.auditoria | tee "$RESULTS_DIR/p02_pending_despues.txt"

log "Auditoria procesada tras reinicio:"
psql_db servicio_c "SELECT tipo, correlacion_id, recibido_en FROM auditoria ORDER BY recibido_en DESC LIMIT 10;" \
    | tee "$RESULTS_DIR/p02_auditoria.txt"

log "P02 completo. Evidencia en $RESULTS_DIR/p02_*"
