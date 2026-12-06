"""Eventos RabbitMQ: publicacion y topologia (exchange topic, DLX, DLQ)."""

import json
import logging
import uuid
from datetime import datetime, timezone

import pika

from .config import DLQ, DLX, EXCHANGE, RABBITMQ

log = logging.getLogger("servicio-b.rabbit")


def _params():
    creds = pika.PlainCredentials(RABBITMQ["user"], RABBITMQ["password"])
    return pika.ConnectionParameters(
        host=RABBITMQ["host"],
        port=RABBITMQ["port"],
        credentials=creds,
        heartbeat=60,
        socket_timeout=2.0,
        blocked_connection_timeout=2.0,
    )


def nuevo_evento(tipo: str, correlacion_id: str, datos: dict) -> dict:
    return {
        "eventId": str(uuid.uuid4()),
        "tipo": tipo,
        "fecha": datetime.now(timezone.utc).isoformat(),
        "correlacionId": correlacion_id,
        "datos": datos,
    }


def publish_event(tipo: str, routing_key: str, correlacion_id: str, datos: dict) -> None:
    """Publica un evento de negocio de forma persistente con publisher confirms.
    Falla de forma explicita si el broker rechaza o no esta disponible."""
    evento = nuevo_evento(tipo, correlacion_id, datos)
    event_id = evento["eventId"]
    conn = None
    try:
        conn = pika.BlockingConnection(_params())
        ch = conn.channel()
        ch.confirm_delivery()
        ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
        ch.basic_publish(
            exchange=EXCHANGE,
            routing_key=routing_key,
            body=json.dumps(evento),
            properties=pika.BasicProperties(
                delivery_mode=2,  # persistente
                content_type="application/json",
            ),
            mandatory=False,
        )
        log.info(
            "Evento publicado (confirmado): tipo=%s routingKey=%s eventId=%s correlacionId=%s",
            tipo, routing_key, event_id, correlacion_id,
        )
    except Exception as exc:  # noqa: BLE001
        log.error(
            "Fallo publicando evento: tipo=%s routingKey=%s eventId=%s correlacionId=%s error=%s",
            tipo, routing_key, event_id, correlacion_id, exc,
        )
        raise
    finally:
        if conn is not None and conn.is_open:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass


def declarar_topologia(ch) -> None:
    ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
    ch.exchange_declare(exchange=DLX, exchange_type="topic", durable=True)
    ch.queue_declare(queue=DLQ, durable=True)
    ch.queue_bind(queue=DLQ, exchange=DLX, routing_key="#")
    for queue, routing_key in (
        ("b.pago_procesado", "pago.procesado"),
        ("b.pago_rechazado", "pago.rechazado"),
    ):
        ch.queue_declare(
            queue=queue,
            durable=True,
            arguments={"x-dead-letter-exchange": DLX},
        )
        ch.queue_bind(queue=queue, exchange=EXCHANGE, routing_key=routing_key)
