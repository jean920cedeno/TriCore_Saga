package com.tricore.pedidos.application;

import com.tricore.pedidos.api.dto.PedidoRequest;
import com.tricore.pedidos.domain.EstadoPedido;
import com.tricore.pedidos.domain.Pedido;
import com.tricore.pedidos.domain.PedidoItem;
import com.tricore.pedidos.infra.InventarioClient;
import com.tricore.pedidos.infra.OutboxService;
import com.tricore.pedidos.infra.PagoGrpcClient;
import com.tricore.pedidos.repository.PedidoRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Orquestador de la Saga de pedido:
 *   1. Reserva de inventario  -> Servicio B (Python) via REST sincrono.
 *   2. Procesamiento de pago  -> Servicio C (Go) via gRPC unary con deadline.
 *   3. Confirmacion o compensacion (liberar reserva) si el pago falla.
 *
 * Se eligio orquestacion porque el coordinador (este servicio) conoce el orden
 * de los pasos y puede decidir la compensacion de forma centralizada; la
 * coreografia dificultaria garantizar el orden reserva -> pago -> compensacion.
 */
@Service
public class PedidoService {

    private static final Logger log = LoggerFactory.getLogger(PedidoService.class);

    private final PedidoRepository pedidoRepository;
    private final InventarioClient inventarioClient;
    private final PagoGrpcClient pagoGrpcClient;
    private final OutboxService outboxService;

    public PedidoService(PedidoRepository pedidoRepository,
                         InventarioClient inventarioClient,
                         PagoGrpcClient pagoGrpcClient,
                         OutboxService outboxService) {
        this.pedidoRepository = pedidoRepository;
        this.inventarioClient = inventarioClient;
        this.pagoGrpcClient = pagoGrpcClient;
        this.outboxService = outboxService;
    }

    @Transactional
    public Pedido crearPedido(PedidoRequest request) {
        Pedido pedido = new Pedido(request.clienteId());
        request.items().forEach(i -> pedido.agregarItem(new PedidoItem(i.sku(), i.cantidad())));
        pedidoRepository.save(pedido);

        // Evento de inicio: queda en outbox en la misma transaccion.
        outboxService.registrarEvento("pedido.creado", "pedido.creado", pedido.getId(),
                Map.of("clienteId", request.clienteId(),
                        "items", request.items().stream()
                                .map(i -> Map.of("sku", i.sku(), "cantidad", i.cantidad()))
                                .toList()));

        UUID reservaId = null;
        try {
            // Paso 1: reservar inventario (REST sincrono a Python).
            List<InventarioClient.Item> items = request.items().stream()
                    .map(i -> new InventarioClient.Item(i.sku(), i.cantidad()))
                    .toList();
            InventarioClient.ReservaResponse reserva = inventarioClient.reservar(pedido.getId(), items);
            reservaId = reserva.reservaId();
            pedido.asignarReserva(reservaId);
            pedido.cambiarEstado(EstadoPedido.RESERVADO, null);
            pedidoRepository.save(pedido);
            log.info("Pedido {} reserva creada: {}", pedido.getId(), reservaId);

            // Paso 2: procesar pago (gRPC a Go, con deadline).
            UUID eventoPagoId = UUID.randomUUID();
            PagoGrpcClient.PagoResultado pago = pagoGrpcClient.procesarPago(
                    pedido.getId(), eventoPagoId,
                    request.pago().montoCentavos(), request.pago().moneda(),
                    request.pago().tarjeta(), request.pago().titular());
            pedido.asignarPago(pago.pagoId());

            if (pago.aprobado()) {
                pedido.cambiarEstado(EstadoPedido.CONFIRMADO, null);
                outboxService.registrarEvento("pedido.confirmado", "pedido.confirmado", pedido.getId(),
                        Map.of("reservaId", reservaId.toString(), "pagoId", pago.pagoId().toString()));
                log.info("Pedido {} CONFIRMADO (pago {})", pedido.getId(), pago.pagoId());
            } else {
                compensar(pedido, reservaId, "pago rechazado: " + pago.motivo());
            }
        } catch (InventarioClient.ReservaException | PagoGrpcClient.PagoGrpcException e) {
            log.warn("Pedido {} fallo en saga: {}", pedido.getId(), e.getMessage());
            if (reservaId != null) {
                compensar(pedido, reservaId, "fallo tecnico: " + e.getMessage());
            } else {
                pedido.cambiarEstado(EstadoPedido.FALLIDO, e.getMessage());
                pedidoRepository.save(pedido);
            }
        }
        return pedidoRepository.save(pedido);
    }

    @Transactional(readOnly = true)
    public Pedido consultar(UUID pedidoId) {
        return pedidoRepository.findById(pedidoId)
                .orElseThrow(() -> new org.springframework.web.server.ResponseStatusException(
                        org.springframework.http.HttpStatus.NOT_FOUND, "Pedido no encontrado"));
    }

    /** Compensacion: libera la reserva de inventario y marca el pedido CANCELADO. */
    private void compensar(Pedido pedido, UUID reservaId, String motivo) {
        try {
            inventarioClient.liberar(reservaId);
            log.info("Pedido {} compensado: reserva {} liberada ({})", pedido.getId(), reservaId, motivo);
        } catch (InventarioClient.ReservaException e) {
            // La compensacion es critica: si falla, queda registrada para
            // intervencion manual / reintento (limitacion documentada en README).
            log.error("Pedido {}: fallo la compensacion de reserva {}: {}",
                    pedido.getId(), reservaId, e.getMessage());
            outboxService.registrarEvento("compensacion.fallida", "compensacion.fallida",
                    pedido.getId(), Map.of("reservaId", reservaId.toString(), "motivo", motivo));
        }
        pedido.cambiarEstado(EstadoPedido.CANCELADO, motivo);
        pedidoRepository.save(pedido);
    }
}
