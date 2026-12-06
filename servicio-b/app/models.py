import uuid
from datetime import datetime, timezone

from sqlalchemy import DateTime, ForeignKey, Integer, String, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from .db import Base


def utcnow():
    return datetime.now(timezone.utc)


class Inventario(Base):
    __tablename__ = "inventario"

    sku: Mapped[str] = mapped_column(String(64), primary_key=True)
    stock: Mapped[int] = mapped_column(Integer, nullable=False)
    stock_minimo: Mapped[int] = mapped_column(Integer, nullable=False, default=10)


class Reserva(Base):
    __tablename__ = "reservas"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    pedido_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False, index=True)
    estado: Mapped[str] = mapped_column(String(20), nullable=False, default="ACTIVA")
    creado_en: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)

    items: Mapped[list["ReservaItem"]] = relationship(
        back_populates="reserva", cascade="all, delete-orphan"
    )


class ReservaItem(Base):
    __tablename__ = "reserva_items"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    reserva_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("reservas.id"), nullable=False
    )
    sku: Mapped[str] = mapped_column(String(64), nullable=False)
    cantidad: Mapped[int] = mapped_column(Integer, nullable=False)

    reserva: Mapped[Reserva] = relationship(back_populates="items")


class EventoProcesado(Base):
    """Idempotencia de consumo: una fila por eventId ya procesado."""

    __tablename__ = "eventos_procesados"

    event_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tipo: Mapped[str] = mapped_column(String(64), nullable=False)
    fecha: Mapped[str | None] = mapped_column(String(64), nullable=True)
    correlacion_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    datos: Mapped[str | None] = mapped_column(Text, nullable=True)
    procesado_en: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Notificacion(Base):
    __tablename__ = "notificaciones"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    pedido_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False, index=True)
    tipo: Mapped[str] = mapped_column(String(64), nullable=False)
    detalle: Mapped[str] = mapped_column(String(500), nullable=False, default="")
    creado_en: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
