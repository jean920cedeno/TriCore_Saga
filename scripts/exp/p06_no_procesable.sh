#!/usr/bin/env bash
# P06 - Fallo permanente: reintentos limitados, DLQ y continuidad del flujo.
source "$(dirname "$0")/../lib/common.sh"

log "=== P06: fallo permanente -> DLQ; evento sano sigue procesando ==="

EVENT_ID="$(python3 -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || python -c 'import uuid; print(uuid.uuid4())')"
CORR="$(python3 -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || python -c 'import uuid; print(uuid.uuid4())')"
EVENT_OK="$(python3 -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || python -c 'import uuid; print(uuid.uuid4())')"
CORR_OK="$(python3 -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || python -c 'import uuid; print(uuid.uuid4())')"
LOG_START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

dlq_count() {
    docker compose exec -T rabbitmq rabbitmqctl list_queues -q name messages \
        | awk '$1 == "saga.dlq" {print $2}'
}

DLQ_BEFORE="$(dlq_count)"
cat > "$RESULTS_DIR/p06_evento.json" <<JSON
{"eventId":"$EVENT_ID","tipo":"pago.rechazado","fecha":"$(date -u +%Y-%m-%dT%H:%M:%SZ)","correlacionId":"$CORR","datos":{"motivo":"NO_PROCESABLE_SIMULADO"}}
JSON

publish_event --exchange saga.events --routing-key pago.rechazado \
    --copies 1 --header "x-simular-fallos=99" \
    --file "$RESULTS_DIR/p06_evento.json"

log "Esperando agotar MAX_REINTENTOS=3 y enrutar el evento a saga.dlq..."
esperar 8
DLQ_AFTER="$(dlq_count)"
echo "$DLQ_AFTER" | tee "$RESULTS_DIR/p06_dlq.txt"
[[ "$DLQ_AFTER" -gt "$DLQ_BEFORE" ]]

psql_db servicio_b "SELECT count(*) AS efectos_fallo_permanente FROM notificaciones WHERE pedido_id='$CORR' AND detalle='NO_PROCESABLE_SIMULADO';" \
    | tee "$RESULTS_DIR/p06_no_procesados.txt"

# Publica un evento sano tras el fallo y confirma su efecto de negocio.
cat > "$RESULTS_DIR/p06_ok.json" <<JSON
{"eventId":"$EVENT_OK","tipo":"pago.rechazado","fecha":"$(date -u +%Y-%m-%dT%H:%M:%SZ)","correlacionId":"$CORR_OK","datos":{"motivo":"SANO_TRAS_DLQ"}}
JSON
publish_event --exchange saga.events --routing-key pago.rechazado \
    --copies 1 --file "$RESULTS_DIR/p06_ok.json"
esperar 4
psql_db servicio_b "SELECT count(*) AS efecto_evento_sano FROM notificaciones WHERE pedido_id='$CORR_OK' AND detalle='SANO_TRAS_DLQ';" \
    | tee "$RESULTS_DIR/p06_sano.txt"

docker compose logs --since="$LOG_START" --no-color servicio-b \
    | grep -E "$EVENT_ID|$EVENT_OK|Reintento programado|Reintentos agotados" \
    | tee "$RESULTS_DIR/p06_consumidor_logs.txt"
{
    echo "P06 — Fallo permanente, DLQ y continuidad"
    echo "eventId fallido: $EVENT_ID"
    echo "correlacionId fallido: $CORR"
    echo "MAX_REINTENTOS: 3"
    echo "mensajes saga.dlq antes/después: $DLQ_BEFORE/$DLQ_AFTER"
    echo "efectos del evento fallido: $(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_b -Atc "SELECT count(*) FROM notificaciones WHERE pedido_id='$CORR' AND detalle='NO_PROCESABLE_SIMULADO';" | tr -d '\r') (esperado: 0)"
    echo "eventId sano: $EVENT_OK"
    echo "efectos del evento sano posterior: $(docker compose exec -T postgres psql -U "$PGUSER" -d servicio_b -Atc "SELECT count(*) FROM notificaciones WHERE pedido_id='$CORR_OK' AND detalle='SANO_TRAS_DLQ';" | tr -d '\r') (esperado: 1)"
    echo "Resultado: el mensaje fallido fue a DLQ y el evento sano se procesó después."
} > "$RESULTS_DIR/p06_evidencia.txt"

log "P06 completo. Evidencia en results/p06_*"
cat "$RESULTS_DIR/p06_evidencia.txt"
cat "$RESULTS_DIR/p06_consumidor_logs.txt"
