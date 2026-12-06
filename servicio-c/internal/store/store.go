package store

import (
	"context"
	"database/sql"
)

func Migrate(ctx context.Context, db *sql.DB) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS pagos (
			id UUID PRIMARY KEY,
			pedido_id UUID NOT NULL,
			evento_id UUID,
			monto_centavos BIGINT NOT NULL,
			moneda VARCHAR(8) NOT NULL,
			tarjeta_masked VARCHAR(20) NOT NULL,
			titular VARCHAR(120) NOT NULL,
			estado VARCHAR(20) NOT NULL,
			motivo VARCHAR(200),
			creado_en TIMESTAMPTZ NOT NULL DEFAULT now()
		)`,
		`CREATE TABLE IF NOT EXISTS auditoria (
			event_id VARCHAR(64) PRIMARY KEY,
			tipo VARCHAR(64) NOT NULL,
			correlacion_id VARCHAR(64) NOT NULL,
			payload TEXT NOT NULL,
			recibido_en TIMESTAMPTZ NOT NULL DEFAULT now()
		)`,
		`CREATE INDEX IF NOT EXISTS idx_pagos_pedido ON pagos(pedido_id)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_pagos_evento_id_unique ON pagos(evento_id)`,
		`CREATE INDEX IF NOT EXISTS idx_auditoria_corr ON auditoria(correlacion_id)`,
	}
	for _, s := range stmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			return err
		}
	}
	return nil
}

// InsertPagoIdempotente inserta el pago; si el evento_id ya existe, consulta y
// rellena el pago persistido (proteccion contra doble cobro por reintento).
func InsertPagoIdempotente(ctx context.Context, db *sql.DB, pago *Pago) (insertado bool, err error) {
	res, err := db.ExecContext(ctx,
		`INSERT INTO pagos (id, pedido_id, evento_id, monto_centavos, moneda, tarjeta_masked, titular, estado, motivo)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		 ON CONFLICT (evento_id) DO NOTHING`,
		pago.ID, pago.PedidoID, pago.EventoID, pago.MontoCentavos, pago.Moneda,
		pago.TarjetaMasked, pago.Titular, pago.Estado, pago.Motivo)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 1 {
		return true, nil
	}

	var motivo sql.NullString
	err = db.QueryRowContext(ctx,
		`SELECT id, estado, motivo FROM pagos WHERE evento_id = $1`,
		pago.EventoID,
	).Scan(&pago.ID, &pago.Estado, &motivo)
	if err != nil {
		return false, err
	}
	if motivo.Valid {
		m := motivo.String
		pago.Motivo = &m
	} else {
		pago.Motivo = nil
	}
	return false, nil
}
