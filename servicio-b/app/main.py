"""Servicio B - Python/FastAPI: inventario y reservas.

Autoridad de datos: stock de inventario y reservas.
API REST consumida por el Servicio A (Java) de forma sincrona.
"""

import logging
import threading
import uuid

import pika
from fastapi import FastAPI, HTTPException
from sqlalchemy import select, text

from . import consumer, inventario, rabbitmq
from .db import Base, SessionLocal, engine
from .models import Inventario, Reserva
from .schemas import ReservaCreate, ReservaEstadoOut, ReservaOut

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("servicio-b")

app = FastAPI(title="Servicio B - Inventario/Reservas", version="1.0.0")


@app.on_event("startup")
def startup() -> None:
    Base.metadata.create_all(engine)
    _asegurar_columnas_eventos()
    _sembrar_inventario()
    threading.Thread(target=consumer.consumer_loop, daemon=True).start()
    log.info("Servicio B iniciado")


def _asegurar_columnas_eventos() -> None:
    """Asegura compatibilidad de esquema en BD existentes para eventos_procesados."""
    stmts = (
        "ALTER TABLE eventos_procesados ADD COLUMN IF NOT EXISTS fecha VARCHAR(64)",
        "ALTER TABLE eventos_procesados ADD COLUMN IF NOT EXISTS correlacion_id VARCHAR(64)",
        "ALTER TABLE eventos_procesados ADD COLUMN IF NOT EXISTS datos TEXT",
    )
    with engine.begin() as conn:
        for stmt in stmts:
            conn.execute(text(stmt))


def _sembrar_inventario() -> None:
    db = SessionLocal()
    try:
        if db.scalar(select(Inventario).limit(1)) is None:
            for i in range(1, 6):
                db.add(Inventario(sku=f"SKU-{i:03d}", stock=100, stock_minimo=10))
            db.commit()
            log.info("Inventario inicial sembrado (SKU-001..SKU-005, stock=100)")
    finally:
        db.close()


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "servicio": "servicio-b"}


@app.post("/reservas", response_model=ReservaOut, status_code=201)
def crear_reserva(body: ReservaCreate) -> ReservaOut:
    db = SessionLocal()
    try:
        reserva = inventario.reservar(db, body.pedido_id, [i.model_dump() for i in body.items])
        return ReservaOut(reserva_id=reserva.id, estado=reserva.estado)
    except inventario.StockInsuficiente as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except pika.exceptions.AMQPError as exc:
        raise HTTPException(status_code=503, detail=f"Broker no disponible: {exc}") from exc
    finally:
        db.close()


@app.post("/reservas/{reserva_id}/liberar", response_model=ReservaOut)
def liberar_reserva(reserva_id: uuid.UUID) -> ReservaOut:
    db = SessionLocal()
    try:
        reserva = inventario.liberar(db, reserva_id)
        if reserva is None:
            raise HTTPException(status_code=404, detail="Reserva no encontrada")
        return ReservaOut(reserva_id=reserva.id, estado=reserva.estado)
    except pika.exceptions.AMQPError as exc:
        raise HTTPException(status_code=503, detail=f"Broker no disponible: {exc}") from exc
    finally:
        db.close()


@app.get("/reservas/pedido/{pedido_id}", response_model=ReservaEstadoOut)
def estado_reserva(pedido_id: uuid.UUID) -> ReservaEstadoOut:
    db = SessionLocal()
    try:
        reserva = db.scalar(select(Reserva).where(Reserva.pedido_id == pedido_id))
        if reserva is None:
            raise HTTPException(status_code=404, detail="Sin reserva para el pedido")
        return ReservaEstadoOut(reserva_id=reserva.id, pedido_id=reserva.pedido_id, estado=reserva.estado)
    finally:
        db.close()


@app.get("/inventario")
def ver_inventario() -> list[dict]:
    db = SessionLocal()
    try:
        filas = db.scalars(select(Inventario).order_by(Inventario.sku)).all()
        return [{"sku": i.sku, "stock": i.stock, "stock_minimo": i.stock_minimo} for i in filas]
    finally:
        db.close()
