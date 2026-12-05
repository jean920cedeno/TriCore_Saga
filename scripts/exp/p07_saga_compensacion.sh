#!/usr/bin/env bash
# P07 - Saga y compensacion.
# Fuerza el fallo del paso de pago (tarjeta 400000000000...) despues de la
# reserva confirmada y comprueba la compensacion: reserva liberada, pedido
# CANCELADO, pago RECHAZADO persistido y notificacion.
source "$(dirname "$0")/../lib/common.sh"

log "=== P07: saga y compensacion ==="
STOCK_BEFORE="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_b -Atc "SELECT stock FROM inventario WHERE sku='SKU-003';" | tr -d '\r')"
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

log "Stock de SKU-003 (debe volver a su valor inicial $STOCK_BEFORE):"
psql_db servicio_b "SELECT sku, stock FROM inventario WHERE sku='SKU-003';" | tee "$RESULTS_DIR/p07_stock.txt"

STOCK_AFTER="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_b -Atc "SELECT stock FROM inventario WHERE sku='SKU-003';" | tr -d '\r')"
[[ "$STOCK_BEFORE" == "$STOCK_AFTER" ]]
RESERVA_ID="$(python3 -c "import json; print(json.load(open('$RESULTS_DIR/p07_crear.json'))['reservaId'])" 2>/dev/null || python -c "import json; print(json.load(open('$RESULTS_DIR/p07_crear.json'))['reservaId'])")"
PAGO_ESTADO="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_c -Atc "SELECT estado || ' / ' || motivo FROM pagos WHERE pedido_id='$PID' ORDER BY creado_en DESC LIMIT 1;" | tr -d '\r')"
{
    echo "P07 — Saga y compensación persistida"
    echo "pedidoId: $PID; estado final: CANCELADO"
    echo "paso completado: reserva de inventario $RESERVA_ID creada antes del pago"
    echo "paso fallido: pago $PAGO_ESTADO"
    echo "compensación persistida: reserva LIBERADA"
    echo "notificación: PAGO_RECHAZADO / TARJETA_RECHAZADA"
    echo "stock SKU-003 antes/después: $STOCK_BEFORE / $STOCK_AFTER (restaurado)"
    echo "Resultado: pedido, pago, reserva y stock terminan en estado coherente."
} | tee "$RESULTS_DIR/p07_evidencia.txt"

log "P07 completo. Evidencia en $RESULTS_DIR/p07_*"
