package com.tricore.pedidos.api.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

import java.util.List;

public record PedidoRequest(
        @NotBlank String clienteId,
        @NotEmpty List<@Valid ItemRequest> items,
        @NotNull @Valid PagoRequest pago
) {
    public record ItemRequest(
            @NotBlank String sku,
            @NotNull @Min(1) Integer cantidad
    ) {
    }

    public record PagoRequest(
            @NotNull @Min(1) Long montoCentavos,
            @NotBlank String moneda,
            @NotBlank String tarjeta,
            @NotBlank String titular
    ) {
    }
}
