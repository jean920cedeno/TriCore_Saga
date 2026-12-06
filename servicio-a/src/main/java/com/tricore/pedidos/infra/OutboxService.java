package com.tricore.pedidos.infra;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tricore.pedidos.config.RabbitConfig;
import com.tricore.pedidos.domain.OutboxEvento;
import com.tricore.pedidos.repository.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Outbox: los eventos se guardan en BD dentro de la transaccion del caso de uso
 * y este relay los publica a RabbitMQ esperando confirmacion del broker antes
 * de marcarlos como publicados.
 */
@Service
public class OutboxService {

    private static final Logger log = LoggerFactory.getLogger(OutboxService.class);
    private static final long CONFIRM_TIMEOUT_SECONDS = 5L;

    private final OutboxRepository repository;
    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;

    public OutboxService(OutboxRepository repository,
                         RabbitTemplate rabbitTemplate,
                         ObjectMapper objectMapper,
                         TransactionTemplate transactionTemplate) {
        this.repository = repository;
        this.rabbitTemplate = rabbitTemplate;
        this.objectMapper = objectMapper;
        this.transactionTemplate = transactionTemplate;
    }

    /** Construye y persiste un evento de negocio en el outbox (misma TX del caller). */
    public void registrarEvento(String tipo, String routingKey, UUID correlacionId, Object datos) {
        try {
            String eventId = UUID.randomUUID().toString();
            ObjectNode payload = objectMapper.createObjectNode();
            payload.put("eventId", eventId);
            payload.put("tipo", tipo);
            payload.put("fecha", Instant.now().toString());
            payload.put("correlacionId", correlacionId.toString());
            payload.set("datos", objectMapper.valueToTree(datos));

            OutboxEvento evento = new OutboxEvento(tipo, routingKey, objectMapper.writeValueAsString(payload));
            repository.save(evento);
            log.info("Outbox: evento {} registrado (eventId={} correlacionId={})", tipo, eventId, correlacionId);
        } catch (Exception e) {
            throw new IllegalStateException("No se pudo registrar evento en outbox", e);
        }
    }

    @Scheduled(fixedDelayString = "${servicio.outbox-retry-ms:2000}")
    public void despacharPendientes() {
        List<OutboxEvento> pendientes = repository.findByPublicadoEnIsNullOrderByCreadoEnAsc();
        for (OutboxEvento evento : pendientes) {
            EventMeta meta = extraerMetadatos(evento);
            try {
                Message message = MessageBuilder
                        .withBody(evento.getPayload().getBytes(StandardCharsets.UTF_8))
                        .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                        .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                        .build();
                CorrelationData correlationData = new CorrelationData(meta.eventId());

                rabbitTemplate.send(RabbitConfig.EXCHANGE, evento.getRoutingKey(), message, correlationData);
                CorrelationData.Confirm confirm = correlationData.getFuture()
                        .get(CONFIRM_TIMEOUT_SECONDS, TimeUnit.SECONDS);

                if (confirm != null && confirm.isAck()) {
                    marcarPublicadoEnTx(evento.getId());
                    log.info("Outbox: evento {} publicado (routingKey={} eventId={} correlacionId={})",
                            evento.getTipo(), evento.getRoutingKey(), meta.eventId(), meta.correlacionId());
                } else {
                    String causa = (confirm != null && confirm.getReason() != null) ? confirm.getReason() : "sin causa";
                    log.warn("Outbox: NACK del broker para evento {} (routingKey={} eventId={} correlacionId={} causa={}); permanecera pendiente",
                            evento.getTipo(), evento.getRoutingKey(), meta.eventId(), meta.correlacionId(), causa);
                    break;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.error("Outbox: espera de confirmacion interrumpida para evento {} (eventId={} correlacionId={}): {}",
                        evento.getTipo(), meta.eventId(), meta.correlacionId(), e.getMessage());
                break;
            } catch (Exception e) {
                log.warn("Outbox: fallo publicando evento {} (routingKey={} eventId={} correlacionId={}): {}",
                        evento.getTipo(), evento.getRoutingKey(), meta.eventId(), meta.correlacionId(), e.getMessage());
                break;
            }
        }
    }

    private void marcarPublicadoEnTx(UUID outboxId) {
        transactionTemplate.executeWithoutResult(status ->
                repository.findById(outboxId).ifPresent(managed -> {
                    managed.marcarPublicado();
                    repository.save(managed);
                })
        );
    }

    private EventMeta extraerMetadatos(OutboxEvento evento) {
        String eventId = evento.getId().toString();
        String correlacionId = "desconocido";
        try {
            JsonNode root = objectMapper.readTree(evento.getPayload());
            if (root.hasNonNull("eventId") && !root.get("eventId").asText().isBlank()) {
                eventId = root.get("eventId").asText();
            }
            if (root.hasNonNull("correlacionId") && !root.get("correlacionId").asText().isBlank()) {
                correlacionId = root.get("correlacionId").asText();
            }
        } catch (Exception ignored) {
            // Fallback al id del registro outbox si el payload no es JSON parseable.
        }
        return new EventMeta(eventId, correlacionId);
    }

    private record EventMeta(String eventId, String correlacionId) {
    }
}
