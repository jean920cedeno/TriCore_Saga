#!/usr/bin/env bash
# P08 - Persistencia local, outbox pendiente y despacho tras recuperar el broker.
source "$(dirname "$0")/../lib/common.sh"

log "=== P08: caída de RabbitMQ y recuperación del outbox ==="
LOG_START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
broker_up=0
restore_broker() {
    if ((broker_up == 0)); then
        docker compose start rabbitmq >/dev/null 2>&1 || true
    fi
}
trap restore_broker EXIT

docker compose stop rabbitmq
log "RabbitMQ detenido; creando pedido confirmado y guardando el cambio local."
crear_pedido "p08" "$(pedido_ok)" > "$RESULTS_DIR/p08_crear.json"
cat "$RESULTS_DIR/p08_crear.json"; echo
PID="$(pedido_id_de "$RESULTS_DIR/p08_crear.json")"
PEDIDO_JSON="$(consultar_pedido "$PID")"
PEDIDO_ESTADO="$(printf '%s' "$PEDIDO_JSON" | python3 -c 'import json,sys;print(json.load(sys.stdin)["estado"])' 2>/dev/null || printf '%s' "$PEDIDO_JSON" | python -c 'import json,sys;print(json.load(sys.stdin)["estado"])')"
log "Cambio local persistido: pedidoId=$PID estado=$PEDIDO_ESTADO"
printf '%s\n' "$PEDIDO_JSON" | tee "$RESULTS_DIR/p08_pedido_local.txt"

log "Outbox del pedido con publicado_en nulo mientras RabbitMQ está detenido:"
psql_db servicio_a "SELECT tipo, routing_key, publicado_en FROM outbox_eventos WHERE payload LIKE '%$PID%' ORDER BY creado_en;" \
    | tee "$RESULTS_DIR/p08_outbox_pendiente.txt"
PENDING_BEFORE="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_a -Atc "SELECT count(*) FROM outbox_eventos WHERE payload LIKE '%$PID%' AND publicado_en IS NULL;" | tr -d '\r')"
[[ "$PENDING_BEFORE" -ge 1 ]]

docker compose start rabbitmq
broker_up=1
log "RabbitMQ reiniciado; esperando salud, despacho del outbox y auditoría del evento."
for _ in $(seq 1 30); do
    if docker compose exec -T rabbitmq rabbitmq-diagnostics -q ping >/dev/null 2>&1; then break; fi
    sleep 1
done

PENDING_AFTER="$PENDING_BEFORE"
AUDIT_COUNT=0
for _ in $(seq 1 30); do
    PENDING_AFTER="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_a -Atc "SELECT count(*) FROM outbox_eventos WHERE payload LIKE '%$PID%' AND publicado_en IS NULL;" | tr -d '\r')"
    AUDIT_COUNT="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_c -Atc "SELECT count(*) FROM auditoria WHERE correlacion_id='$PID' AND tipo='pedido.confirmado';" | tr -d '\r')"
    if [[ "$PENDING_AFTER" == "0" && "$AUDIT_COUNT" -ge 1 ]]; then break; fi
    sleep 1
done
[[ "$PENDING_AFTER" == "0" ]]
[[ "$AUDIT_COUNT" == "1" ]]

log "Eventos del pedido despachados (publicado_en debe estar lleno):"
psql_db servicio_a "SELECT tipo, routing_key, publicado_en FROM outbox_eventos WHERE payload LIKE '%$PID%' ORDER BY creado_en;" \
    | tee "$RESULTS_DIR/p08_outbox_despues.txt"
echo "$PENDING_AFTER" | tee "$RESULTS_DIR/p08_outbox_pendientes_despues.txt"

PAYMENT_COUNT="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_c -Atc "SELECT count(*) FROM pagos WHERE pedido_id='$PID';" | tr -d '\r')"
RESERVA_ESTADO="$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_b -Atc "SELECT estado FROM reservas WHERE pedido_id='$PID' ORDER BY creado_en DESC LIMIT 1;" | tr -d '\r')"
[[ "$PAYMENT_COUNT" == "1" ]]
psql_db servicio_c "SELECT count(*) AS pagos FROM pagos WHERE pedido_id='$PID';" | tee "$RESULTS_DIR/p08_pagos.txt"
psql_db servicio_b "SELECT estado FROM reservas WHERE pedido_id='$PID' ORDER BY creado_en DESC LIMIT 1;" | tee "$RESULTS_DIR/p08_reserva.txt"
psql_db servicio_c "SELECT tipo, count(*) FROM auditoria WHERE correlacion_id='$PID' GROUP BY tipo ORDER BY tipo;" \
    | tee "$RESULTS_DIR/p08_auditoria.txt"

docker compose logs --since="$LOG_START" --no-color servicio-a servicio-c \
    | grep -E "$PID|Outbox: evento pedido\.(creado|confirmado) publicado|conexion y topologia recuperadas" \
    | tee "$RESULTS_DIR/p08_logs.txt"
{
    echo "P08 — Outbox pendiente y recuperación de RabbitMQ"
    echo "pedidoId: $PID; cambio local: estado $PEDIDO_ESTADO"
    echo "eventos outbox pendientes con broker caído: $PENDING_BEFORE"
    echo "pendientes tras reinicio y relay: $PENDING_AFTER"
    echo "evento pedido.confirmado procesado en auditoría: $AUDIT_COUNT (esperado: 1)"
    echo "pagos persistidos para el pedido: $PAYMENT_COUNT (esperado: 1)"
    echo "estado de reserva: $RESERVA_ESTADO"
    echo "Resultado: outbox despachado, evento procesado una vez y sin pago duplicado."
    if [[ "$RESERVA_ESTADO" == "ACTIVA" ]]; then
        echo "Observación: pago.procesado no está en el outbox de servicio-c; se perdió con RabbitMQ detenido y la reserva quedó ACTIVA."
    fi
} | tee "$RESULTS_DIR/p08_evidencia.txt"

log "P08 completo. Evidencia en results/p08_*"
