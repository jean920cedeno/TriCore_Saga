#!/usr/bin/env bash
# P04 - Entrega duplicada.
# Republica el MISMO eventId dos veces y comprueba que el efecto de negocio
# no se ejecuta dos veces (idempotencia por eventId).
#
# Uso: bash scripts/exp/p04_duplicado.sh
# Requiere python3 + pika en el entorno, o usar la imagen de servicio-b:
#   docker compose exec servicio-b python scripts/tools/publish_event.py ...
source "$(dirname "$0")/../lib/common.sh"

log "=== P04: entrega duplicada ==="

# 1) Generar un pago rechazado real para tener un evento de negocio.
crear_pedido "p04" "$(pedido_rechazo)" >/dev/null
PID=$(pedido_id_de "$RESULTS_DIR/p04_crear.json")
esperar 3
log "Pedido rechazo $PID -> $(consultar_pedido "$PID")"

# 2) Contar efectos de la reentrega manual (detalle=REENTREGA_MANUAL).
CUENTA() {
    docker compose exec -T postgres psql -U "$PGUSER" -d servicio_b -At \
        -c "SELECT count(*) FROM notificaciones WHERE pedido_id='$PID' AND detalle LIKE '%REENTREGA_MANUAL%';" \
        | tr -d '[:space:]'
}
log "Efectos REENTREGA_MANUAL antes: $(CUENTA)"

# 3) Generar un eventId unico por corrida (sobreescribible con P04_EVENT_ID)
#    y republicar dos copias con ese mismo eventId para simular reentrega del broker.
EVENT_ID="${P04_EVENT_ID:-$(python3 -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || python -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || uuidgen)}"
log "Usando eventId=$EVENT_ID para la prueba de entrega duplicada"

cat > "$RESULTS_DIR/p04_evento.json" <<JSON
{"eventId":"$EVENT_ID","tipo":"pago.rechazado","fecha":"$(date -u +%Y-%m-%dT%H:%M:%SZ)","correlacionId":"$PID","datos":{"motivo":"REENTREGA_MANUAL"}}
JSON

publish_event \
    --exchange saga.events --routing-key pago.rechazado \
    --event-id "$EVENT_ID" --copies 2 --file "$RESULTS_DIR/p04_evento.json"

esperar 3
DESPUES=$(CUENTA)
EVENTO_COUNT=$(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_b -At \
    -c "SELECT count(*) FROM eventos_procesados WHERE event_id='$EVENT_ID';" \
    | tr -d '[:space:]')
log "Efectos REENTREGA_MANUAL despues de publicar 2 copias con mismo eventId ($EVENT_ID): $DESPUES (esperado: 1)"
log "Registros en eventos_procesados para eventId=$EVENT_ID: $EVENTO_COUNT (esperado: 1)"
psql_db servicio_b "SELECT tipo, detalle, creado_en FROM notificaciones WHERE pedido_id='$PID';" \
    | tee "$RESULTS_DIR/p04_notificaciones.txt"
psql_db servicio_b "SELECT event_id, tipo, correlacion_id, procesado_en FROM eventos_procesados WHERE event_id='$EVENT_ID';" \
    | tee "$RESULTS_DIR/p04_evento_procesado.txt"

[[ "$DESPUES" == "1" ]]
[[ "$EVENTO_COUNT" == "1" ]]

log "P04 completo. Evidencia en $RESULTS_DIR/p04_*"
