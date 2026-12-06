#!/usr/bin/env python3
"""Publica un evento JSON a un exchange de RabbitMQ (para pruebas P04-P06).

Uso:
  python3 publish_event.py --exchange saga.events --routing-key pago.rechazado \
      --file evento.json [--copies 2] [--header x-simular-fallos=2]

Variables de entorno: RABBITMQ_HOST, RABBITMQ_PORT, RABBITMQ_USER,
RABBITMQ_PASSWORD (por defecto localhost:5672 tricore/tricore_dev).

Puede ejecutarse en el host (pip install pika) o dentro del contenedor:
  docker compose exec servicio-b python /app/scripts/tools/publish_event.py ...
"""

import argparse
import json
import os
import sys

try:
    import pika
except ImportError:
    sys.exit("Falta pika. Instala con: pip install pika  (o ejecuta dentro de servicio-b)")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--exchange", required=True)
    ap.add_argument("--routing-key", required=True)
    ap.add_argument("--file", required=True, help="JSON del evento a publicar")
    ap.add_argument("--copies", type=int, default=1)
    ap.add_argument("--event-id", default=None,
                    help="Sobrescribe eventId en el payload JSON antes de publicar")
    ap.add_argument("--header", action="append", default=[],
                    help="Header AMQP key=value (repetible)")
    args = ap.parse_args()

    body = open(args.file, "rb").read()
    payload = json.loads(body)  # valida JSON
    if args.event_id:
        payload["eventId"] = args.event_id
        body = json.dumps(payload).encode("utf-8")

    headers = {}
    for h in args.header:
        k, _, v = h.partition("=")
        try:
            headers[k] = int(v)
        except ValueError:
            headers[k] = v

    creds = pika.PlainCredentials(
        os.getenv("RABBITMQ_USER", "tricore"),
        os.getenv("RABBITMQ_PASSWORD", "tricore_dev"),
    )
    params = pika.ConnectionParameters(
        host=os.getenv("RABBITMQ_HOST", "localhost"),
        port=int(os.getenv("RABBITMQ_PORT", "5672")),
        credentials=creds,
        heartbeat=30,
    )
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.exchange_declare(exchange=args.exchange, exchange_type="topic", durable=True)

    for i in range(args.copies):
        ch.basic_publish(
            exchange=args.exchange,
            routing_key=args.routing_key,
            body=body,
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json",
                headers=headers or None,
            ),
        )
        print(f"publicada copia {i + 1}/{args.copies} -> {args.exchange}/{args.routing_key}")
    conn.close()


if __name__ == "__main__":
    main()
