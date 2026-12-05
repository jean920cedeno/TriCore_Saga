import os

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg://tricore:tricore_dev@localhost:5432/servicio_b",
)

RABBITMQ = {
    "host": os.getenv("RABBITMQ_HOST", "localhost"),
    "port": int(os.getenv("RABBITMQ_PORT", "5672")),
    "user": os.getenv("RABBITMQ_USER", "tricore"),
    "password": os.getenv("RABBITMQ_PASSWORD", "tricore_dev"),
}

EXCHANGE = "saga.events"
DLX = "saga.dlx"
DLQ = "saga.dlq"

MAX_REINTENTOS = 3
STOCK_MINIMO_ALERTA = int(os.getenv("STOCK_MINIMO_ALERTA", "5"))
