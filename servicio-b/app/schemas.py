import uuid

from pydantic import BaseModel, Field


class ItemIn(BaseModel):
    sku: str
    cantidad: int = Field(gt=0)


class ReservaCreate(BaseModel):
    pedido_id: uuid.UUID
    items: list[ItemIn]


class ReservaOut(BaseModel):
    reserva_id: uuid.UUID
    estado: str


class ReservaEstadoOut(BaseModel):
    reserva_id: uuid.UUID
    pedido_id: uuid.UUID
    estado: str
