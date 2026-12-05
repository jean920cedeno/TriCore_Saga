package com.tricore.pedidos.api.dto;

import java.time.LocalDateTime;
import java.util.UUID;

public record PedidoResponse(
        UUID pedidoId,
        String clienteId,
        String estado,
        UUID reservaId,
        UUID pagoId,
        String motivoFallo,
        LocalDateTime creadoEn
) {
}
