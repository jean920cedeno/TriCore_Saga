package com.tricore.pedidos.infra;

import com.tricore.pedidos.grpc.PagoServiceGrpc;
import com.tricore.pedidos.grpc.ProcesarPagoRequest;
import com.tricore.pedidos.grpc.ProcesarPagoResponse;
import io.grpc.ConnectivityState;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.channel.ChannelOption;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Cliente gRPC hacia el Servicio C (Go) para procesar pagos.
 * Aplica deadline explicito; si Go esta indisponible se propaga el error
 * (nunca se devuelve exito falso).
 */
@Component
public class PagoGrpcClient {

    private final String host;
    private final int port;
    private final long timeoutMs;
    private ManagedChannel channel;

    public PagoGrpcClient(
            @Value("${servicio.c-grpc-host}") String host,
            @Value("${servicio.c-grpc-port}") int port,
            @Value("${servicio.grpc-timeout-ms}") long timeoutMs) {
        this.host = host;
        this.port = port;
        this.timeoutMs = timeoutMs;
    }

    @PostConstruct
    void init() {
        int connectTimeoutMs = (int) Math.max(500L, Math.min(timeoutMs / 2, 1000L));
        this.channel = NettyChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .withOption(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectTimeoutMs)
                .build();
    }

    @PreDestroy
    void shutdown() throws InterruptedException {
        if (channel != null) {
            channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    public record PagoResultado(boolean aprobado, UUID pagoId, String estado, String motivo) {
    }

    public PagoResultado procesarPago(UUID pedidoId, UUID eventoId, long montoCentavos,
                                      String moneda, String tarjeta, String titular) {
        ProcesarPagoRequest request = ProcesarPagoRequest.newBuilder()
                .setPedidoId(pedidoId.toString())
                .setEventoId(eventoId.toString())
                .setMontoCentavos(montoCentavos)
                .setMoneda(moneda)
                .setTarjeta(tarjeta)
                .setTitular(titular)
                .build();

        if (channel.getState(false) == ConnectivityState.TRANSIENT_FAILURE) {
            channel.resetConnectBackoff();
        }
        PagoServiceGrpc.PagoServiceBlockingStub stub = PagoServiceGrpc.newBlockingStub(channel);
        try {
            ProcesarPagoResponse response = stub
                    .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                    .withWaitForReady()
                    .procesarPago(request);
            return new PagoResultado(
                    response.getAprobado(),
                    UUID.fromString(response.getPagoId()),
                    response.getEstado(),
                    response.getMotivo());
        } catch (StatusRuntimeException e) {
            throw new PagoGrpcException("llamada gRPC a servicio-c fallo: " + e.getStatus(), e);
        }
    }

    public static class PagoGrpcException extends RuntimeException {
        public PagoGrpcException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
