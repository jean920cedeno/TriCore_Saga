"""Logica de negocio de inventario y reservas (autoridad de datos de stock)."""

import json
import logging
import uuid

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from . import rabbitmq
from .config import STOCK_MINIMO_ALERTA
from .models import EventoProcesado, Inventario, Notificacion, Reserva, ReservaItem

log = logging.getLogger("servicio-b.inventario")


class StockInsuficiente(Exception):
    pass


def _publicar_seguro(tipo: str, routing_key: str, correlacion_id: str, datos: dict) -> None:
    """Best-effort: el estado de negocio ya quedo persistido; si el broker
    esta caido el evento se pierde (limitacion documentada en README).
    El outbox transaccional vive en el Servicio A."""
    try:
        rabbitmq.publish_event(tipo, routing_key, correlacion_id, datos)
    except Exception as exc:  # noqa: BLE001
        log.error(
            "Evento no publicado (best-effort): tipo=%s routingKey=%s correlacionId=%s error=%s",
            tipo, routing_key, correlacion_id, exc,
        )


def _descontar_stock(db: Session, sku: str, cantidad: int) -> Inventario:
    inv = db.get(Inventario, sku)
    if inv is None:
        raise StockInsuficiente(f"SKU desconocido: {sku}")
    if inv.stock < cantidad:
        raise StockInsuficiente(f"Stock insuficiente para {sku}: disponible={inv.stock} pedido={cantidad}")
    inv.stock -= cantidad
    return inv


def _reponer_stock(db: Session, sku: str, cantidad: int) -> None:
    inv = db.get(Inventario, sku)
    if inv is not None:
        inv.stock += cantidad


def reservar(db: Session, pedido_id: uuid.UUID, items: list[dict]) -> Reserva:
    """Reserva stock de forma atomica. Si algo falla, no queda reserva parcial."""
    reserva = Reserva(pedido_id=pedido_id, estado="ACTIVA")
    db.add(reserva)
    db.flush()

    afectados = []
    try:
        for item in items:
            inv = _descontar_stock(db, item["sku"], item["cantidad"])
            db.add(ReservaItem(reserva_id=reserva.id, sku=item["sku"], cantidad=item["cantidad"]))
            afectados.append((inv, item["sku"], item["cantidad"]))
        db.commit()
    except Exception:
        db.rollback()
        raise

    for inv, sku, _ in afectados:
        if inv.stock < inv.stock_minimo or inv.stock < STOCK_MINIMO_ALERTA:
            _publicar_seguro(
                "inventario.stock_bajo",
                "inventario.stock_bajo",
                str(pedido_id),
                {"sku": sku, "stock": inv.stock, "stockMinimo": inv.stock_minimo},
            )

    _publicar_seguro(
        "reserva.creada",
        "reserva.creada",
        str(pedido_id),
        {"reservaId": str(reserva.id), "pedidoId": str(pedido_id)},
    )
    log.info("Reserva creada: reserva=%s pedido=%s", reserva.id, pedido_id)
    return reserva


def publicar_reservas_liberadas(reservas: list[tuple[str, str]]) -> None:
    """Publica eventos reserva.liberada luego de confirmar la transaccion en BD."""
    for reserva_id_str, pedido_id_str in reservas:
        _publicar_seguro(
            "reserva.liberada",
            "reserva.liberada",
            pedido_id_str,
            {"reservaId": reserva_id_str, "pedidoId": pedido_id_str},
        )


def liberar(
    db: Session,
    reserva_id: uuid.UUID,
    *,
    commit: bool = True,
    publish: bool = True,
) -> Reserva | None:
    """Compensacion: devuelve el stock. Idempotente por estado de la reserva con bloqueo de fila."""
    reserva = db.scalar(
        select(Reserva).where(Reserva.id == reserva_id).with_for_update()
    )
    if reserva is None:
        return None
    if reserva.estado != "ACTIVA":
        return reserva  # ya liberada/confirmada: efecto ya aplicado

    items = db.scalars(select(ReservaItem).where(ReservaItem.reserva_id == reserva.id)).all()
    for item in items:
        _reponer_stock(db, item.sku, item.cantidad)
    reserva.estado = "LIBERADA"
    reserva_id_str = str(reserva.id)
    pedido_id_str = str(reserva.pedido_id)
    if commit:
        db.commit()

    if publish:
        publicar_reservas_liberadas([(reserva_id_str, pedido_id_str)])
    log.info("Reserva liberada (compensacion): reserva=%s pedido=%s", reserva_id_str, pedido_id_str)
    return reserva


def confirmar_por_pago(db: Session, pedido_id_str: str) -> int:
    """Consumidor de pago.procesado: confirma reservas activas del pedido (sin commit)."""
    pedido_id = uuid.UUID(pedido_id_str)
    reservas = db.scalars(
        select(Reserva)
        .where(Reserva.pedido_id == pedido_id, Reserva.estado == "ACTIVA")
        .with_for_update()
    ).all()
    for r in reservas:
        r.estado = "CONFIRMADA"
    if reservas:
        log.info("Reservas CONFIRMADA para pedido %s (%d)", pedido_id, len(reservas))
    return len(reservas)


def registrar_rechazo_pago(db: Session, evento: dict) -> list[tuple[str, str]]:
    """Consumidor de pago.rechazado: notificacion + liberacion idempotente (sin commit).
    Devuelve la lista de (reserva_id, pedido_id) liberadas para publicar tras commit."""
    pedido_id = uuid.UUID(evento["correlacionId"])
    datos = evento.get("datos", {})
    db.add(Notificacion(
        pedido_id=pedido_id,
        tipo="PAGO_RECHAZADO",
        detalle=str(datos.get("motivo", "sin motivo"))[:500],
    ))

    # Si Java no alcanzo a compensar (p.ej. orden de eventos), liberamos aqui
    # de forma idempotente dentro de la misma transaccion con bloqueo de fila.
    reservas = db.scalars(
        select(Reserva)
        .where(Reserva.pedido_id == pedido_id, Reserva.estado == "ACTIVA")
        .with_for_update()
    ).all()
    liberadas: list[tuple[str, str]] = []
    for r in reservas:
        r_id = str(r.id)
        p_id = str(r.pedido_id)
        liberar(db, r.id, commit=False, publish=False)
        liberadas.append((r_id, p_id))

    log.info("Pago rechazado registrado para pedido %s", pedido_id)
    return liberadas


def ya_procesado(db: Session, event_id: str) -> bool:
    return db.get(EventoProcesado, event_id) is not None


def registrar_evento_procesado(db: Session, evento: dict) -> bool:
    """Inserta EventoProcesado dentro de un SAVEPOINT en la transaccion activa.
    Devuelve False si ya existe (conflicto de clave primaria)."""
    event_id = evento.get("eventId")
    if not event_id:
        return True
    datos = evento.get("datos")
    datos_json = json.dumps(datos) if datos is not None else None
    try:
        with db.begin_nested():
            db.add(EventoProcesado(
                event_id=str(event_id),
                tipo=str(evento.get("tipo", "?")),
                fecha=str(evento["fecha"]) if evento.get("fecha") is not None else None,
                correlacion_id=str(evento["correlacionId"]) if evento.get("correlacionId") is not None else None,
                datos=datos_json,
            ))
            db.flush()
        return True
    except IntegrityError:
        return False
