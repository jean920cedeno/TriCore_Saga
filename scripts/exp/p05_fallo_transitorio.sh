#!/usr/bin/env bash
# P05 - Error transitorio durante el consumo.
# Publica un pago.rechazado con header x-simular-fallos=2: el consumidor de
# servicio-b falla 2 veces (reintentos) y luego procesa correctamente.
source "$(dirname "$0")/../lib/common.sh"

log "=== P05: error transitorio durante el consumo ==="

# Cada ejecución usa IDs nuevos para que la prueba pueda repetirse sin que la
# protección de idempotencia descarte el evento antes de simular los fallos.
EVENT_ID="$(python3 -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || python -c 'import uuid; print(uuid.uuid4())')"
CORR="$(python3 -c 'import uuid; print(uuid.uuid4())' 2>/dev/null || python -c 'import uuid; print(uuid.uuid4())')"
cat > "$RESULTS_DIR/p05_evento.json" <<JSON
{"eventId":"$EVENT_ID","tipo":"pago.rechazado","fecha":"$(date -u +%Y-%m-%dT%H:%M:%SZ)","correlacionId":"$CORR","datos":{"motivo":"FALLO_TRANSITORIO_SIMULADO"}}
JSON
LOG_START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

publish_event \
    --exchange saga.events --routing-key pago.rechazado \
    --copies 1 --header "x-simular-fallos=2" \
    --file "$RESULTS_DIR/p05_evento.json"

log "Evento publicado con x-simular-fallos=2. Observar logs de servicio-b:"
log "  docker compose logs -f servicio-b | grep -E 'Reintento|Fallo transitorio|Evento procesado'"
esperar 10

log "Notificaciones registradas (esperado: 1, tras 2 reintentos):"
psql_db servicio_b "SELECT count(*) AS efectos_negocio FROM notificaciones WHERE pedido_id='$CORR' AND detalle='FALLO_TRANSITORIO_SIMULADO';" \
    | tee "$RESULTS_DIR/p05_notificaciones.txt"

log "P05 completo. Evidencia en $RESULTS_DIR/p05_* (adjuntar logs de servicio-b)"
docker compose logs --since="$LOG_START" --no-color servicio-b \
    | grep -E "$EVENT_ID|Reintento programado|Fallo transitorio simulado" \
    | tee "$RESULTS_DIR/p05_consumidor_logs.txt"
{
    echo "P05 — Fallo transitorio y recuperación"
    echo "eventId: $EVENT_ID"
    echo "correlacionId/pedidoId: $CORR"
    echo "fallos controlados: 2; reintentos programados: 2; procesamiento final esperado: 1"
    echo "Efecto esperado: una notificación FALLO_TRANSITORIO_SIMULADO"
} > "$RESULTS_DIR/p05_evidencia.txt"
cat "$RESULTS_DIR/p05_evidencia.txt"
cat "$RESULTS_DIR/p05_consumidor_logs.txt"
