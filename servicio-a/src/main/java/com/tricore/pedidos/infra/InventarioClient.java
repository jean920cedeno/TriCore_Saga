package com.tricore.pedidos.infra;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestClientResponseException;

import java.util.List;
import java.util.UUID;

/**
 * Cliente REST hacia el Servicio B (Python/FastAPI) para reservar y liberar
 * inventario. Comunicacion sincrona con finalidad de negocio real (inventario).
 */
@Component
public class InventarioClient {

    private final RestClient restClient;

    public InventarioClient(@Value("${servicio.b-url}") String baseUrl) {
        this.restClient = RestClient.builder().baseUrl(baseUrl).build();
    }

    public record Item(String sku, Integer cantidad) {
    }

    public record ReservaResponse(@JsonProperty("reserva_id") UUID reservaId, String estado) {
    }

    public ReservaResponse reservar(UUID pedidoId, List<Item> items) {
        ReservaRequest request = new ReservaRequest(pedidoId, items);
        try {
            return restClient.post()
                    .uri("/reservas")
                    .body(request)
                    .retrieve()
                    .body(ReservaResponse.class);
        } catch (RestClientResponseException e) {
            throw new ReservaException("servicio-b respondio " + e.getStatusCode() + ": " + e.getResponseBodyAsString(), e);
        } catch (RestClientException e) {
            throw new ReservaException("error de comunicacion con servicio-b al reservar: " + e.getMessage(), e);
        }
    }

    public void liberar(UUID reservaId) {
        try {
            restClient.post()
                    .uri("/reservas/{id}/liberar", reservaId)
                    .retrieve()
                    .toBodilessEntity();
        } catch (RestClientResponseException e) {
            throw new ReservaException("liberar reserva " + reservaId + " fallo: " + e.getStatusCode(), e);
        } catch (RestClientException e) {
            throw new ReservaException("error de comunicacion con servicio-b al liberar reserva " + reservaId + ": " + e.getMessage(), e);
        }
    }

    private record ReservaRequest(@JsonProperty("pedido_id") UUID pedidoId, List<Item> items) {
    }

    public static class ReservaException extends RuntimeException {
        public ReservaException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
