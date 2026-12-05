"""Consumidor RabbitMQ del Servicio B.

- b.pago_procesado: confirma reservas activas del pedido.
- b.pago_rechazado: registra notificacion y libera reserva (idempotente).

Garantias:
- Idempotencia por eventId (tabla eventos_procesados).
- Reintentos limitados via header x-retry-count; al agotarse, nack -> DLX/DLQ.
- Hook de prueba x-simular-fallos (header del mensaje) para P05/P06.
"""

import json
import logging

import pika

from . import inventario, rabbitmq
from .config import MAX_REINTENTOS
from .db import SessionLocal

log = logging.getLogger("servicio-b.consumer")

_fallos_simulados = {}  # eventId -> fallos ya simulados en esta instancia


def _handle_event(evento: dict) -> None:
    tipo = evento.get("tipo")
    db = SessionLocal()
    try:
        if tipo == "pago.procesado":
            inventario.confirmar_por_pago(db, evento["correlacionId"])
        elif tipo == "pago.rechazado":
            inventario.registrar_rechazo_pago(db, evento)
        else:
            log.warning("Tipo de evento no manejado por servicio-b: %s", tipo)
    finally:
        db.close()


def _reencolar(channel, method, properties, body, headers):
    """Reintento limitado: republica con x-retry-count incrementado y hace ACK
    de la copia original (evita requeue infinito en la misma entrega)."""
    nuevos_headers = dict(headers or {})
    nuevos_headers["x-retry-count"] = int(nuevos_headers.get("x-retry-count", 0)) + 1
    props = pika.BasicProperties(
        delivery_mode=2,
        content_type="application/json",
        headers=nuevos_headers,
    )
    channel.basic_publish(
        exchange=method.exchange,
        routing_key=method.routing_key,
        body=body,
        properties=props,
    )
    channel.basic_ack(delivery_tag=method.delivery_tag)
    log.warning("Reintento programado (intento %s) para %s",
                nuevos_headers["x-retry-count"], method.routing_key)


def _on_message(channel, method, properties, body):
    headers = dict(properties.headers or {})
    event_id = None
    try:
        evento = json.loads(body)
        event_id = evento.get("eventId")
        tipo = evento.get("tipo", "?")

        # Idempotencia: si ya se proceso este eventId, solo ACK.
        db = SessionLocal()
        try:
            if event_id and inventario.ya_procesado(db, event_id):
                log.info("Evento duplicado ignorado (idempotencia): %s", event_id)
                channel.basic_ack(delivery_tag=method.delivery_tag)
                return
        finally:
            db.close()

        # Hook de prueba: x-simular-fallos=N provoca N fallos transitorios.
        simular = int(headers.get("x-simular-fallos", 0))
        if simular > 0:
            ya = _fallos_simulados.get(event_id, 0)
            if ya < simular:
                _fallos_simulados[event_id] = ya + 1
                raise RuntimeError(f"Fallo transitorio simulado {ya + 1}/{simular}")

        _handle_event(evento)

        if event_id:
            db = SessionLocal()
            try:
                inventario.marcar_procesado(db, event_id, tipo)
            finally:
                db.close()

        channel.basic_ack(delivery_tag=method.delivery_tag)
        log.info("Evento procesado: tipo=%s eventId=%s", tipo, event_id)

    except Exception as exc:  # noqa: BLE001
        log.error("Error procesando mensaje: %s", exc)
        reintentos = int(headers.get("x-retry-count", 0))
        if reintentos < MAX_REINTENTOS:
            _reencolar(channel, method, properties, body, headers)
        else:
            # Reintentos agotados -> nack sin requeue: la cola lo envia a la DLQ.
            log.error("Reintentos agotados, enviando a DLQ: %s", event_id)
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


def consumer_loop() -> None:
    """Bucle bloqueante del consumidor; se ejecuta en un hilo daemon."""
    while True:
        try:
            conn = pika.BlockingConnection(rabbitmq._params())
            ch = conn.channel()
            rabbitmq.declarar_topologia(ch)
            for queue in ("b.pago_procesado", "b.pago_rechazado"):
                ch.basic_qos(prefetch_count=1)
                ch.basic_consume(queue=queue, on_message_callback=_on_message)
            log.info("Consumidor servicio-b iniciado (colas b.pago_procesado, b.pago_rechazado)")
            ch.start_consuming()
        except Exception as exc:  # noqa: BLE001
            log.error("Conexion RabbitMQ perdida (%s); reintentando en 5s", exc)
            import time
            time.sleep(5)
