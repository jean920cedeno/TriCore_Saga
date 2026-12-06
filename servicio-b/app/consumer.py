"""Consumidor RabbitMQ del Servicio B.

- b.pago_procesado: confirma reservas activas del pedido.
- b.pago_rechazado: registra notificacion y libera reserva (idempotente).

Garantias:
- Idempotencia atomica por eventId (tabla eventos_procesados en la misma TX).
- Reintentos limitados dirigidos a la cola origen (sin fan-out a c.auditoria)
  via header x-retry-count; al agotarse, nack -> DLX/DLQ.
- Hook de prueba x-simular-fallos (header del mensaje) para P05/P06.
"""

import functools
import json
import logging
import time

import pika

from . import inventario, rabbitmq
from .config import MAX_REINTENTOS
from .db import SessionLocal

log = logging.getLogger("servicio-b.consumer")

_fallos_simulados = {}  # eventId -> fallos ya simulados en esta instancia
_REINTENTO_BACKOFF_S = 0.5


def _parse_int_header(headers: dict, key: str) -> int:
    try:
        return max(0, int(headers.get(key, 0)))
    except (TypeError, ValueError):
        return 0


def _reencolar(
    ack_channel,
    retry_channel,
    method,
    body,
    headers,
    queue_name: str,
    event_id: str | None = None,
    correlacion_id: str | None = None,
) -> None:
    """Reintento limitado: espera breve backoff, republica con publisher confirms
    directamente a la cola origen (exchange '', mandatory=True) y solo hace ACK
    de la copia original tras confirmacion del broker."""
    time.sleep(_REINTENTO_BACKOFF_S)
    nuevos_headers = dict(headers or {})
    nuevos_headers["x-retry-count"] = _parse_int_header(nuevos_headers, "x-retry-count") + 1
    props = pika.BasicProperties(
        delivery_mode=2,
        content_type="application/json",
        headers=nuevos_headers,
    )
    try:
        retry_channel.basic_publish(
            exchange="",
            routing_key=queue_name,
            body=body,
            properties=props,
            mandatory=True,
        )
    except (pika.exceptions.NackError, pika.exceptions.UnroutableError) as exc:
        log.error(
            "Fallo confirmando reintento en cola=%s eventId=%s correlacionId=%s error=%s; enviando a DLQ",
            queue_name, event_id, correlacion_id, exc,
        )
        ack_channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    ack_channel.basic_ack(delivery_tag=method.delivery_tag)
    log.warning(
        "Reintento programado (intento %s) cola=%s eventId=%s correlacionId=%s",
        nuevos_headers["x-retry-count"], queue_name, event_id, correlacion_id,
    )


def _on_message(
    channel,
    method,
    properties,
    body,
    *,
    queue_name: str,
    retry_channel,
) -> None:
    headers = dict(properties.headers or {})
    event_id = None
    correlacion_id = None
    tipo = "?"
    try:
        evento = json.loads(body)
        event_id = evento.get("eventId")
        correlacion_id = evento.get("correlacionId")
        tipo = evento.get("tipo", "?")

        reservas_liberadas: list[tuple[str, str]] = []
        db = SessionLocal()
        try:
            # Idempotencia: si ya se proceso este eventId, solo ACK.
            if event_id and inventario.ya_procesado(db, event_id):
                log.info(
                    "Evento duplicado ignorado (idempotencia): tipo=%s eventId=%s correlacionId=%s",
                    tipo, event_id, correlacion_id,
                )
                channel.basic_ack(delivery_tag=method.delivery_tag)
                return

            # Hook de prueba: x-simular-fallos=N provoca N fallos transitorios.
            simular = _parse_int_header(headers, "x-simular-fallos")
            if simular > 0:
                ya = _fallos_simulados.get(event_id, 0)
                if ya < simular:
                    _fallos_simulados[event_id] = ya + 1
                    raise RuntimeError(f"Fallo transitorio simulado {ya + 1}/{simular}")

            # Idempotencia + efecto de negocio en una sola transaccion atomica.
            if event_id and not inventario.registrar_evento_procesado(db, evento):
                db.rollback()
                log.info(
                    "Evento duplicado ignorado (concurrencia): tipo=%s eventId=%s correlacionId=%s",
                    tipo, event_id, correlacion_id,
                )
                channel.basic_ack(delivery_tag=method.delivery_tag)
                return

            if tipo == "pago.procesado":
                inventario.confirmar_por_pago(db, evento["correlacionId"])
            elif tipo == "pago.rechazado":
                reservas_liberadas = inventario.registrar_rechazo_pago(db, evento)
            else:
                log.warning(
                    "Tipo de evento no manejado por servicio-b: tipo=%s eventId=%s correlacionId=%s",
                    tipo, event_id, correlacion_id,
                )

            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

        # Publicar eventos salientes solo despues de confirmar la transaccion local.
        if reservas_liberadas:
            inventario.publicar_reservas_liberadas(reservas_liberadas)

        channel.basic_ack(delivery_tag=method.delivery_tag)
        log.info(
            "Evento procesado: tipo=%s eventId=%s correlacionId=%s",
            tipo, event_id, correlacion_id,
        )

    except Exception as exc:  # noqa: BLE001
        log.error(
            "Error procesando mensaje: tipo=%s eventId=%s correlacionId=%s error=%s",
            tipo, event_id, correlacion_id, exc,
        )
        reintentos = _parse_int_header(headers, "x-retry-count")
        if reintentos < MAX_REINTENTOS:
            _reencolar(
                channel, retry_channel, method, body, headers, queue_name,
                event_id=event_id, correlacion_id=correlacion_id,
            )
        else:
            # Reintentos agotados -> nack sin requeue: la cola lo envia a la DLQ.
            log.error(
                "Reintentos agotados, enviando a DLQ: tipo=%s eventId=%s correlacionId=%s",
                tipo, event_id, correlacion_id,
            )
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


def consumer_loop() -> None:
    """Bucle bloqueante del consumidor; se ejecuta en un hilo daemon."""
    while True:
        conn = None
        try:
            conn = pika.BlockingConnection(rabbitmq._params())
            ch = conn.channel()
            rabbitmq.declarar_topologia(ch)
            retry_ch = conn.channel()
            retry_ch.confirm_delivery()
            ch.basic_qos(prefetch_count=1)
            for queue in ("b.pago_procesado", "b.pago_rechazado"):
                ch.basic_consume(
                    queue=queue,
                    on_message_callback=functools.partial(
                        _on_message,
                        queue_name=queue,
                        retry_channel=retry_ch,
                    ),
                )
            log.info("Consumidor servicio-b iniciado (colas b.pago_procesado, b.pago_rechazado)")
            ch.start_consuming()
        except Exception as exc:  # noqa: BLE001
            log.error("Conexion RabbitMQ perdida (%s); reintentando en 5s", exc)
            time.sleep(5)
        finally:
            if conn is not None and conn.is_open:
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass
