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
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Orquestador de la Saga de pedido:
 *   1. Reserva de inventario  -> Servicio B (Python) via REST sincrono.
 *   2. Procesamiento de pago  -> Servicio C (Go) via gRPC unary con deadline.
 *   3. Confirmacion o compensacion (liberar reserva) si el pago falla.
 *
 * Cada transicion de estado local y su evento Outbox se confirman en una
 * transaccion corta independiente para evitar retener conexiones de BD
 * durante llamadas remotas REST/gRPC y exponer estados intermedios reales.
 */
@Service
public class PedidoService {

    private static final Logger log = LoggerFactory.getLogger(PedidoService.class);

    private final PedidoRepository pedidoRepository;
    private final InventarioClient inventarioClient;
    private final PagoGrpcClient pagoGrpcClient;
    private final OutboxService outboxService;
    private final TransactionTemplate transactionTemplate;

    public PedidoService(PedidoRepository pedidoRepository,
                         InventarioClient inventarioClient,
                         PagoGrpcClient pagoGrpcClient,
                         OutboxService outboxService,
                         TransactionTemplate transactionTemplate) {
        this.pedidoRepository = pedidoRepository;
        this.inventarioClient = inventarioClient;
        this.pagoGrpcClient = pagoGrpcClient;
        this.outboxService = outboxService;
        this.transactionTemplate = transactionTemplate;
    }

    public Pedido crearPedido(PedidoRequest request) {
        // TX 1: crear pedido en PENDIENTE + registrar evento pedido.creado en outbox.
        Pedido pedido = transactionTemplate.execute(status -> {
            Pedido nuevo = new Pedido(request.clienteId());
            request.items().forEach(i -> nuevo.agregarItem(new PedidoItem(i.sku(), i.cantidad())));
            Pedido guardado = pedidoRepository.save(nuevo);

            outboxService.registrarEvento("pedido.creado", "pedido.creado", guardado.getId(),
                    Map.of("clienteId", request.clienteId(),
                            "items", request.items().stream()
                                    .map(i -> Map.of("sku", i.sku(), "cantidad", i.cantidad()))
                                    .toList()));
            return guardado;
        });

        UUID pedidoId = pedido.getId();
        UUID reservaId = null;
        try {
            // Paso 1 (fuera de TX): reservar inventario via REST sincrono a Python.
            List<InventarioClient.Item> items = request.items().stream()
                    .map(i -> new InventarioClient.Item(i.sku(), i.cantidad()))
                    .toList();
            InventarioClient.ReservaResponse reserva = inventarioClient.reservar(pedidoId, items);
            reservaId = reserva.reservaId();
            final UUID reservaConfirmadaId = reservaId;

            // TX 2: persistir reservaId y transicionar a RESERVADO antes del pago.
            try {
                pedido = transactionTemplate.execute(status -> {
                    Pedido actual = obtenerPedido(pedidoId);
                    actual.asignarReserva(reservaConfirmadaId);
                    actual.cambiarEstado(EstadoPedido.RESERVADO, null);
                    return pedidoRepository.save(actual);
                });
            } catch (RuntimeException txEx) {
                log.error("Pedido {} fallo al persistir estado RESERVADO tras reserva {}; intentando liberar: {}",
                        pedidoId, reservaConfirmadaId, txEx.getMessage());
                try {
                    inventarioClient.liberar(reservaConfirmadaId);
                    log.info("Pedido {} reserva {} liberada tras fallo local en TX 2", pedidoId, reservaConfirmadaId);
                } catch (InventarioClient.ReservaException libEx) {
                    log.error("Pedido {} fallo liberacion best-effort de reserva {} tras error en TX 2: {}",
                            pedidoId, reservaConfirmadaId, libEx.getMessage());
                }
                throw txEx;
            }
            log.info("Pedido {} reserva creada: {}", pedidoId, reservaId);

            // Paso 2 (fuera de TX): procesar pago via gRPC a Go con deadline.
            UUID eventoPagoId = UUID.randomUUID();
            PagoGrpcClient.PagoResultado pago = pagoGrpcClient.procesarPago(
                    pedidoId, eventoPagoId,
                    request.pago().montoCentavos(), request.pago().moneda(),
                    request.pago().tarjeta(), request.pago().titular());

            if (pago.aprobado()) {
                // TX 3a: confirmar pedido + encolar pedido.confirmado en outbox.
                pedido = transactionTemplate.execute(status -> {
                    Pedido actual = obtenerPedido(pedidoId);
                    actual.asignarPago(pago.pagoId());
                    actual.cambiarEstado(EstadoPedido.CONFIRMADO, null);
                    outboxService.registrarEvento("pedido.confirmado", "pedido.confirmado", pedidoId,
                            Map.of("reservaId", reservaConfirmadaId.toString(), "pagoId", pago.pagoId().toString()));
                    return pedidoRepository.save(actual);
                });
                log.info("Pedido {} CONFIRMADO (pago {})", pedidoId, pago.pagoId());
            } else {
                pedido = compensar(pedidoId, reservaId, pago.pagoId(), "pago rechazado: " + pago.motivo());
            }
        } catch (InventarioClient.ReservaException | PagoGrpcClient.PagoGrpcException e) {
            log.warn("Pedido {} fallo en saga: {}", pedidoId, e.getMessage());
            if (reservaId != null) {
                pedido = compensar(pedidoId, reservaId, null, "fallo tecnico: " + e.getMessage());
            } else {
                // TX 2a: fallo antes de obtener reserva -> marcar FALLIDO.
                String motivoFallo = e.getMessage();
                pedido = transactionTemplate.execute(status -> {
                    Pedido actual = obtenerPedido(pedidoId);
                    actual.cambiarEstado(EstadoPedido.FALLIDO, motivoFallo);
                    return pedidoRepository.save(actual);
                });
            }
        }
        return pedido;
    }

    @Transactional(readOnly = true)
    public Pedido consultar(UUID pedidoId) {
        return pedidoRepository.findById(pedidoId)
                .orElseThrow(() -> new org.springframework.web.server.ResponseStatusException(
                        org.springframework.http.HttpStatus.NOT_FOUND, "Pedido no encontrado"));
    }

    /** Compensacion: libera la reserva fuera de TX y luego confirma CANCELADO en TX corta. */
    private Pedido compensar(UUID pedidoId, UUID reservaId, UUID pagoId, String motivo) {
        boolean compensacionFallida = false;
        try {
            inventarioClient.liberar(reservaId);
            log.info("Pedido {} compensado: reserva {} liberada ({})", pedidoId, reservaId, motivo);
        } catch (InventarioClient.ReservaException e) {
            // La compensacion es critica: si falla, queda registrada para
            // intervencion manual / reintento (limitacion documentada en README).
            compensacionFallida = true;
            log.error("Pedido {}: fallo la compensacion de reserva {}: {}",
                    pedidoId, reservaId, e.getMessage());
        }

        final boolean registrarFalloCompensacion = compensacionFallida;
        // TX 3b: transicionar a CANCELADO y registrar compensacion.fallida si aplica.
        return transactionTemplate.execute(status -> {
            Pedido actual = obtenerPedido(pedidoId);
            if (pagoId != null) {
                actual.asignarPago(pagoId);
            }
            actual.cambiarEstado(EstadoPedido.CANCELADO, motivo);
            if (registrarFalloCompensacion) {
                outboxService.registrarEvento("compensacion.fallida", "compensacion.fallida",
                        pedidoId, Map.of("reservaId", reservaId.toString(), "motivo", motivo));
            }
            return pedidoRepository.save(actual);
        });
    }

    private Pedido obtenerPedido(UUID pedidoId) {
        return pedidoRepository.findById(pedidoId)
                .orElseThrow(() -> new IllegalStateException("Pedido no encontrado: " + pedidoId));
    }
}
