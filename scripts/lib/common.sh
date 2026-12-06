#!/usr/bin/env bash
# Funciones comunes para las pruebas experimentales P01-P10.
# Uso: source scripts/lib/common.sh

set -euo pipefail

# Importa valores del .env local sin eval (tambien tolera CRLF en Windows).
# Las variables ya definidas en el entorno mantienen prioridad.
ENV_FILE="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/.env"
if [[ -f "$ENV_FILE" ]]; then
    while IFS='=' read -r env_key env_value || [[ -n "${env_key:-}" ]]; do
        env_key="${env_key//$'\r'/}"
        env_value="${env_value%$'\r'}"
        [[ "$env_key" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || continue
        if [[ ! -v "$env_key" ]]; then
            export "$env_key=$env_value"
        fi
    done < "$ENV_FILE"
fi

GATEWAY="${GATEWAY:-http://localhost:8080}"
API_A="${API_A:-http://localhost:8081}"
API_B="${API_B:-http://localhost:8000}"
RABBIT_USER="${RABBITMQ_USER:-tricore}"
RABBIT_PASS="${RABBITMQ_PASSWORD:-tricore_dev}"
PGUSER="${POSTGRES_USER:-tricore}"
RESULTS_DIR="${RESULTS_DIR:-results}"

mkdir -p "$RESULTS_DIR"

log() { echo "[$(date +%H:%M:%S)] $*"; }

# Crea un pedido. $1 = nombre del escenario (para el archivo), $2 = payload JSON.
# Imprime el JSON de respuesta y guarda en results/<escenario>_crear.json
crear_pedido() {
    local escenario="$1" payload="$2"
    curl -sS -X POST "$GATEWAY/api/pedidos" \
        -H "Content-Type: application/json" \
        -d "$payload" | tee "$RESULTS_DIR/${escenario}_crear.json"
}

pedido_ok() {
    cat <<'JSON'
{"clienteId":"cli-001","items":[{"sku":"SKU-001","cantidad":2},{"sku":"SKU-002","cantidad":1}],"pago":{"montoCentavos":2599,"moneda":"USD","tarjeta":"4111111111111111","titular":"Cliente Prueba"}}
JSON
}

pedido_rechazo() {
    cat <<'JSON'
{"clienteId":"cli-002","items":[{"sku":"SKU-003","cantidad":1}],"pago":{"montoCentavos":9999,"moneda":"USD","tarjeta":"4000000000000002","titular":"Cliente Rechazo"}}
JSON
}

pedido_stock_insuficiente() {
    cat <<'JSON'
{"clienteId":"cli-003","items":[{"sku":"SKU-001","cantidad":99999}],"pago":{"montoCentavos":100,"moneda":"USD","tarjeta":"4111111111111111","titular":"Cliente Stock"}}
JSON
}

pedido_id_de() {
    # $1 = archivo json de respuesta de crear_pedido
    python3 -c "import json,sys;print(json.load(open(sys.argv[1]))['pedidoId'])" "$1" 2>/dev/null \
        || python -c "import json,sys;print(json.load(open(sys.argv[1]))['pedidoId'])" "$1"
}

consultar_pedido() {
    curl -sS "$GATEWAY/api/pedidos/$1"
}

consultar_reserva() {
    curl -sS "$GATEWAY/b/reservas/pedido/$1"
}

ver_inventario() {
    curl -sS "$GATEWAY/b/inventario"
}

# psql dentro del contenedor postgres. $1 = base de datos, resto = SQL.
psql_db() {
    local db="$1"; shift
    docker compose exec -T postgres psql -U "$PGUSER" -d "$db" -c "$*"
}

# Mensajes pendientes en una cola via API de management.
cola_pending() {
    local cola="$1"
    curl -sS -u "$RABBIT_USER:$RABBIT_PASS" \
        "http://localhost:15672/api/queues/%2F/$cola" \
        | python3 -c "import json,sys;d=json.load(sys.stdin);print(d.get('messages',0))" 2>/dev/null \
        || curl -sS -u "$RABBIT_USER:$RABBIT_PASS" \
        "http://localhost:15672/api/queues/%2F/$cola" \
        | python -c "import json,sys;d=json.load(sys.stdin);print(d.get('messages',0))"
}

esperar() { sleep "${1:-3}"; }

# Publica un evento JSON en RabbitMQ. Usa python3+pika local si esta disponible;
# si no, copia la herramienta al contenedor servicio-b y la ejecuta alli.
publish_event() {
    local tool="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/tools/publish_event.py"
    if python3 -c "import pika" 2>/dev/null; then
        python3 "$tool" "$@"
    else
        docker compose cp "$tool" servicio-b:/tmp/publish_event.py
        local -a container_args=()
        while (($#)); do
            if [[ "$1" == "--file" ]]; then
                shift
                if (($# == 0)); then
                    log "publish_event requiere una ruta despues de --file"
                    return 2
                fi
                docker compose cp "$1" servicio-b:/tmp/publish_event_payload.json
                container_args+=(--file /tmp/publish_event_payload.json)
                shift
            else
                container_args+=("$1")
                shift
            fi
        done
        MSYS_NO_PATHCONV=1 docker compose exec -T servicio-b python /tmp/publish_event.py "${container_args[@]}"
    fi
}
