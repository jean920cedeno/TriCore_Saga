#!/usr/bin/env bash
# P05 - Error transitorio durante el consumo.
# Publica un pago.rechazado con header x-simular-fallos=2: el consumidor de
# servicio-b falla 2 veces (reintentos) y luego procesa correctamente.
source "$(dirname "$0")/../lib/common.sh"

log "=== P05: error transitorio durante el consumo ==="

PID="p05-$(date +%s)"
# correlacionId debe ser UUID para el consumidor; usamos uno fijo de prueba.
CORR="aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
cat > "$RESULTS_DIR/p05_evento.json" <<JSON
{"eventId":"66666666-7777-8888-9999-000000000001","tipo":"pago.rechazado","fecha":"$(date -u +%Y-%m-%dT%H:%M:%SZ)","correlacionId":"$CORR","datos":{"motivo":"FALLO_TRANSITORIO_SIMULADO"}}
JSON

publish_event \
    --exchange saga.events --routing-key pago.rechazado \
    --copies 1 --header "x-simular-fallos=2" \
    --file "$RESULTS_DIR/p05_evento.json"

log "Evento publicado con x-simular-fallos=2. Observar logs de servicio-b:"
log "  docker compose logs -f servicio-b | grep -E 'Reintento|Fallo transitorio|Evento procesado'"
esperar 10

log "Notificaciones registradas (esperado: 1, tras 2 reintentos):"
psql_db servicio_b "SELECT tipo, detalle FROM notificaciones WHERE pedido_id='$CORR';" \
    | tee "$RESULTS_DIR/p05_notificaciones.txt"

log "P05 completo. Evidencia en $RESULTS_DIR/p05_* (adjuntar logs de servicio-b)"
