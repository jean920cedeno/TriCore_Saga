// Package pagos implementa el servicio gRPC de procesamiento de pagos.
//
// Reglas de negocio (simuladas):
//   - Tarjetas que empiezan por "400000000000" se rechazan (pruebas P07/P10).
//   - Montos <= 0 o > 1.000.000 centavos se rechazan.
//   - El resto se aprueban.
package pagos

import (
	"context"
	"database/sql"
	"log"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pagopb "tricore-saga/servicio-c/internal/gen"
	"tricore-saga/servicio-c/internal/rabbitmq"
	"tricore-saga/servicio-c/internal/store"
)

type Service struct {
	pagopb.UnimplementedPagoServiceServer
	db  *sql.DB
	rmq *rabbitmq.Client
}

func NewService(db *sql.DB, rmq *rabbitmq.Client) *Service {
	return &Service{db: db, rmq: rmq}
}

func maskCard(t string) string {
	if len(t) <= 4 {
		return "****"
	}
	return "****" + t[len(t)-4:]
}

// ProcesarPago implementa la operacion unary del contrato .proto.
func (s *Service) ProcesarPago(ctx context.Context, req *pagopb.ProcesarPagoRequest) (*pagopb.ProcesarPagoResponse, error) {
	pedidoID, err := uuid.Parse(req.GetPedidoId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "pedido_id no es UUID valido")
	}
	eventoID, err := uuid.Parse(req.GetEventoId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "evento_id no es UUID valido")
	}

	aprobado, motivo := evaluar(req)
	estado := "RECHAZADO"
	if aprobado {
		estado = "APROBADO"
	}

	pago := &store.Pago{
		ID:            uuid.New(),
		PedidoID:      pedidoID,
		EventoID:      &eventoID,
		MontoCentavos: req.GetMontoCentavos(),
		Moneda:        req.GetMoneda(),
		TarjetaMasked: maskCard(req.GetTarjeta()),
		Titular:       req.GetTitular(),
		Estado:        estado,
	}
	if !aprobado {
		m := motivo
		pago.Motivo = &m
	}

	// Idempotencia: si el evento_id ya existe, devolvemos el pago persistido sin
	// duplicar efecto de negocio ni republicar eventos.
	insertado, err := store.InsertPagoIdempotente(ctx, s.db, pago)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "persistencia: %v", err)
	}
	if !insertado {
		persistedAprobado := pago.Estado == "APROBADO"
		persistedMotivo := ""
		if pago.Motivo != nil {
			persistedMotivo = *pago.Motivo
		}
		log.Printf("Pago duplicado ignorado por idempotencia: requestEventId=%s correlacionId=%s pagoId=%s estado=%s",
			eventoID, pedidoID, pago.ID, pago.Estado)
		return &pagopb.ProcesarPagoResponse{
			Aprobado: persistedAprobado,
			PagoId:   pago.ID.String(),
			Estado:   pago.Estado,
			Motivo:   persistedMotivo,
		}, nil
	}

	// Evento de negocio asincrono con publisher confirms (Publish registra fallos explicitamente).
	tipo := "pago.procesado"
	if !aprobado {
		tipo = "pago.rechazado"
	}
	_ = s.rmq.Publish(tipo, tipo, pedidoID.String(), map[string]any{
		"pagoId": pago.ID.String(),
		"estado": estado,
		"motivo": motivo,
	})
	log.Printf("Pago %s registrado: pago=%s requestEventId=%s correlacionId=%s monto=%d%s motivo=%q",
		estado, pago.ID, eventoID, pedidoID, req.GetMontoCentavos(), req.GetMoneda(), motivo)

	return &pagopb.ProcesarPagoResponse{
		Aprobado: aprobado,
		PagoId:   pago.ID.String(),
		Estado:   estado,
		Motivo:   motivo,
	}, nil
}

func evaluar(req *pagopb.ProcesarPagoRequest) (bool, string) {
	monto := req.GetMontoCentavos()
	tarjeta := strings.TrimSpace(req.GetTarjeta())
	if monto <= 0 {
		return false, "MONTO_INVALIDO"
	}
	if monto > 1_000_000 {
		return false, "MONTO_EXCEDE_LIMITE"
	}
	if tarjeta == "" {
		return false, "TARJETA_VACIA"
	}
	// Tarjeta de prueba que siempre se rechaza (P07/P10).
	if strings.HasPrefix(strings.ReplaceAll(tarjeta, " ", ""), "400000000000") {
		return false, "TARJETA_RECHAZADA"
	}
	return true, ""
}

