#!/usr/bin/env bash
# P06 - Mensaje no procesable.
# Publica un evento con x-simular-fallos=99: agota los reintentos, va a la DLQ
# (saga.dlq) y no bloquea el resto del trabajo.
source "$(dirname "$0")/../lib/common.sh"

log "=== P06: mensaje no procesable -> DLQ ==="

CORR="bbbbbbbb-cccc-dddd-eeee-ffffffffffff"
cat > "$RESULTS_DIR/p06_evento.json" <<JSON
{"eventId":"66666666-7777-8888-9999-000000000002","tipo":"pago.rechazado","fecha":"$(date -u +%Y-%m-%dT%H:%M:%SZ)","correlacionId":"$CORR","datos":{"motivo":"NO_PROCESABLE_SIMULADO"}}
JSON

publish_event \
    --exchange saga.events --routing-key pago.rechazado \
    --copies 1 --header "x-simular-fallos=99" \
    --file "$RESULTS_DIR/p06_evento.json"

log "Esperando reintentos y envio a DLQ..."
esperar 12

log "Mensajes en saga.dlq (esperado >=1):"
cola_pending saga.dlq | tee "$RESULTS_DIR/p06_dlq.txt"

log "El mensaje no debe aparecer como notificacion procesada:"
psql_db servicio_b "SELECT count(*) AS procesados FROM notificaciones WHERE pedido_id='$CORR';" \
    | tee "$RESULTS_DIR/p06_no_procesados.txt"

# Verificar que el resto del trabajo no se bloqueo: evento sano despues.
CORR2="cccccccc-dddd-eeee-ffff-000000000000"
cat > "$RESULTS_DIR/p06_ok.json" <<JSON
{"eventId":"66666666-7777-8888-9999-000000000003","tipo":"pago.rechazado","fecha":"$(date -u +%Y-%m-%dT%H:%M:%SZ)","correlacionId":"$CORR2","datos":{"motivo":"SANO_TRAS_DLQ"}}
JSON
publish_event \
    --exchange saga.events --routing-key pago.rechazado \
    --copies 1 --file "$RESULTS_DIR/p06_ok.json"
esperar 4
psql_db servicio_b "SELECT count(*) AS sano_procesado FROM notificaciones WHERE pedido_id='$CORR2';" \
    | tee "$RESULTS_DIR/p06_sano.txt"

log "P06 completo. Evidencia en $RESULTS_DIR/p06_* (adjuntar logs de servicio-b)"
