package store

import (
	"context"
	"database/sql"
	"time"

	"github.com/google/uuid"
)

type Pago struct {
	ID            uuid.UUID
	PedidoID      uuid.UUID
	EventoID      *uuid.UUID
	MontoCentavos int64
	Moneda        string
	TarjetaMasked string
	Titular       string
	Estado        string // APROBADO | RECHAZADO
	Motivo        *string
	CreadoEn      time.Time
}

// RegistrarAuditoria inserta un evento de auditoria; ON CONFLICT DO NOTHING
// garantiza idempotencia ante reentregas del mismo eventId.
func RegistrarAuditoria(ctx context.Context, db *sql.DB, eventID, tipo, correlacionID, payload string) error {
	_, err := db.ExecContext(ctx,
		`INSERT INTO auditoria (event_id, tipo, correlacion_id, payload)
		 VALUES ($1,$2,$3,$4)
		 ON CONFLICT (event_id) DO NOTHING`,
		eventID, tipo, correlacionID, payload)
	return err
}
