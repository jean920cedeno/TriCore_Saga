#!/usr/bin/env bash
# P08 - Caida del broker / Outbox.
# Detiene RabbitMQ, ejecuta un pedido (cambio local + outbox pendiente),
# reinicia el broker y comprueba el despacho posterior sin efectos duplicados.
source "$(dirname "$0")/../lib/common.sh"

log "=== P08: caida del broker y outbox ==="

docker compose stop rabbitmq
log "rabbitmq detenido. Creando pedido (los cambios locales deben persistir)..."
crear_pedido "p08" "$(pedido_ok)" > "$RESULTS_DIR/p08_crear.json"
cat "$RESULTS_DIR/p08_crear.json"; echo
PID=$(pedido_id_de "$RESULTS_DIR/p08_crear.json")
log "pedidoId=$PID estado=$(consultar_pedido "$PID" | python3 -c 'import json,sys;print(json.load(sys.stdin)["estado"])' 2>/dev/null || echo '?')"

log "Eventos pendientes en outbox (publicado_en IS NULL):"
psql_db servicio_a "SELECT tipo, routing_key, creado_en FROM outbox_eventos WHERE publicado_en IS NULL ORDER BY creado_en;" \
    | tee "$RESULTS_DIR/p08_outbox_pendiente.txt"

docker compose start rabbitmq
log "rabbitmq reiniciado. Esperando al relay del outbox (fixedDelay 2s)..."
esperar 10

log "Outbox tras reintento (publicado_en debe estar lleno):"
psql_db servicio_a "SELECT tipo, routing_key, publicado_en FROM outbox_eventos ORDER BY creado_en DESC LIMIT 5;" \
    | tee "$RESULTS_DIR/p08_outbox_despues.txt"
psql_db servicio_a "SELECT count(*) AS pendientes FROM outbox_eventos WHERE publicado_en IS NULL;" \
    | tee "$RESULTS_DIR/p08_outbox_pendientes_despues.txt"

log "Efectos finales sin duplicados:"
psql_db servicio_c "SELECT count(*) AS pagos FROM pagos WHERE pedido_id='$PID';" | tee "$RESULTS_DIR/p08_pagos.txt"
psql_db servicio_b "SELECT estado FROM reservas WHERE pedido_id='$PID';" | tee "$RESULTS_DIR/p08_reserva.txt"
psql_db servicio_c "SELECT tipo, count(*) FROM auditoria WHERE correlacion_id='$PID' GROUP BY tipo;" \
    | tee "$RESULTS_DIR/p08_auditoria.txt"

log "P08 completo. Evidencia en $RESULTS_DIR/p08_*"
