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
    """Publica un evento de negocio de forma persistente. Falla de forma
    explicita si el broker no esta disponible (el caller decide)."""
    try:
        conn = pika.BlockingConnection(_params())
        ch = conn.channel()
        ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
        ch.basic_publish(
            exchange=EXCHANGE,
            routing_key=routing_key,
            body=json.dumps(nuevo_evento(tipo, correlacion_id, datos)),
            properties=pika.BasicProperties(
                delivery_mode=2,  # persistente
                content_type="application/json",
            ),
        )
        conn.close()
        log.info("Evento publicado: tipo=%s routingKey=%s correlacion=%s", tipo, routing_key, correlacion_id)
    except Exception as exc:  # noqa: BLE001
        log.error("Fallo publicando evento %s: %s", tipo, exc)
        raise


def declarar_topologia(ch) -> None:
    ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
    ch.exchange_declare(exchange=DLX, exchange_type="direct", durable=True)
    ch.queue_declare(queue=DLQ, durable=True)
    for queue, routing_key in (
        ("b.pago_procesado", "pago.procesado"),
        ("b.pago_rechazado", "pago.rechazado"),
    ):
        # DLX es direct: hay que enlazar las claves exactas de enrutamiento;
        # "#" solo es comodín en un exchange topic.
        ch.queue_bind(queue=DLQ, exchange=DLX, routing_key=routing_key)
        ch.queue_declare(
            queue=queue,
            durable=True,
            arguments={"x-dead-letter-exchange": DLX},
        )
        ch.queue_bind(queue=queue, exchange=EXCHANGE, routing_key=routing_key)
