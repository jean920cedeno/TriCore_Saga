package com.tricore.pedidos.infra;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tricore.pedidos.config.RabbitConfig;
import com.tricore.pedidos.domain.OutboxEvento;
import com.tricore.pedidos.repository.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Outbox: los eventos se guardan en BD dentro de la transaccion del caso de uso
 * y este relay los publica a RabbitMQ de forma asincrona y reintentable.
 */
@Service
public class OutboxService {

    private static final Logger log = LoggerFactory.getLogger(OutboxService.class);

    private final OutboxRepository repository;
    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;

    public OutboxService(OutboxRepository repository, RabbitTemplate rabbitTemplate,
                         ObjectMapper objectMapper) {
        this.repository = repository;
        this.rabbitTemplate = rabbitTemplate;
        this.objectMapper = objectMapper;
    }

    /** Construye y persiste un evento de negocio en el outbox (misma TX del caller). */
    public void registrarEvento(String tipo, String routingKey, UUID correlacionId, Object datos) {
        try {
            ObjectNode payload = objectMapper.createObjectNode();
            payload.put("eventId", UUID.randomUUID().toString());
            payload.put("tipo", tipo);
            payload.put("fecha", Instant.now().toString());
            payload.put("correlacionId", correlacionId.toString());
            payload.set("datos", objectMapper.valueToTree(datos));

            OutboxEvento evento = new OutboxEvento(tipo, routingKey, objectMapper.writeValueAsString(payload));
            repository.save(evento);
            log.info("Outbox: evento {} registrado para correlacion {}", tipo, correlacionId);
        } catch (Exception e) {
            throw new IllegalStateException("No se pudo registrar evento en outbox", e);
        }
    }

    @Scheduled(fixedDelayString = "${servicio.outbox-retry-ms:2000}")
    @Transactional
    public void despacharPendientes() {
        List<OutboxEvento> pendientes = repository.findByPublicadoEnIsNullOrderByCreadoEnAsc();
        for (OutboxEvento evento : pendientes) {
            try {
                rabbitTemplate.convertAndSend(
                        RabbitConfig.EXCHANGE, evento.getRoutingKey(), evento.getPayload());
                evento.marcarPublicado();
                repository.save(evento);
                log.info("Outbox: evento {} publicado (routingKey={})", evento.getTipo(), evento.getRoutingKey());
            } catch (Exception e) {
                log.warn("Outbox: fallo publicando evento {}: {}", evento.getId(), e.getMessage());
            }
        }
    }
}
