package com.tricore.pedidos.api;

import com.tricore.pedidos.api.dto.PedidoRequest;
import com.tricore.pedidos.api.dto.PedidoResponse;
import com.tricore.pedidos.application.PedidoService;
import com.tricore.pedidos.domain.Pedido;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.UUID;

@RestController
@RequestMapping("/api/pedidos")
public class PedidoController {

    private final PedidoService pedidoService;

    public PedidoController(PedidoService pedidoService) {
        this.pedidoService = pedidoService;
    }

    @PostMapping
    public ResponseEntity<PedidoResponse> crear(@Valid @RequestBody PedidoRequest request) {
        Pedido pedido = pedidoService.crearPedido(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(toResponse(pedido));
    }

    @GetMapping("/{id}")
    public PedidoResponse consultar(@PathVariable UUID id) {
        Pedido pedido = pedidoService.consultar(id);
        return toResponse(pedido);
    }

    private PedidoResponse toResponse(Pedido pedido) {
        return new PedidoResponse(
                pedido.getId(),
                pedido.getClienteId(),
                pedido.getEstado().name(),
                pedido.getReservaId(),
                pedido.getPagoId(),
                pedido.getMotivoFallo(),
                pedido.getCreadoEn());
    }
}
