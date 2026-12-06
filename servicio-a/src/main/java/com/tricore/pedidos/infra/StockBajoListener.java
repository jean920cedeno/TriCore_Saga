package com.tricore.pedidos.infra;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tricore.pedidos.domain.AlertaStock;
import com.tricore.pedidos.repository.AlertaStockRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.UUID;

/**
 * Consumidor del Servicio A: alertas de stock bajo publicadas por el Servicio B.
 * Efecto de negocio real: persiste la alerta de forma idempotente por eventId.
 */
@Component
public class StockBajoListener {

    private static final Logger log = LoggerFactory.getLogger(StockBajoListener.class);

    private final AlertaStockRepository alertaStockRepository;
    private final ObjectMapper objectMapper;

    public StockBajoListener(AlertaStockRepository alertaStockRepository,
                             ObjectMapper objectMapper) {
        this.alertaStockRepository = alertaStockRepository;
        this.objectMapper = objectMapper;
    }

    @RabbitListener(queues = "java.stock_bajo")
    public void onStockBajo(Map<String, Object> evento) {
        String eventId = asString(evento.get("eventId"));
        String tipo = asString(evento.get("tipo"));
        if (tipo == null || tipo.isBlank()) {
            tipo = "inventario.stock_bajo";
        }
        String fecha = asString(evento.get("fecha"));
        String correlacionId = asString(evento.get("correlacionId"));

        if (eventId == null || eventId.isBlank()) {
            eventId = UUID.randomUUID().toString();
            log.warn("Alerta de stock bajo sin eventId; asignado fallback eventId={} correlacionId={}",
                    eventId, correlacionId);
        }

        if (alertaStockRepository.existsByEventId(eventId)) {
            log.info("Alerta de stock bajo duplicada ignorada (idempotencia): tipo={} eventId={} correlacionId={}",
                    tipo, eventId, correlacionId);
            return;
        }

        // Los campos de negocio viajan dentro de "datos" (contrato de eventos).
        Object datosObj = evento.get("datos");
        Map<?, ?> d = (datosObj instanceof Map<?, ?> m) ? m : evento;
        String sku = String.valueOf(d.get("sku"));
        Integer stock = asInt(d.get("stock"));
        Integer minimo = asInt(d.get("stockMinimo"));
        String datosJson = serializarDatos(datosObj != null ? datosObj : evento);

        try {
            alertaStockRepository.saveAndFlush(new AlertaStock(
                    eventId, tipo, fecha, correlacionId, datosJson, sku, stock, minimo));
            log.warn("Alerta de stock bajo recibida: tipo={} eventId={} correlacionId={} sku={} stock={} minimo={}",
                    tipo, eventId, correlacionId, sku, stock, minimo);
        } catch (DataIntegrityViolationException e) {
            if (alertaStockRepository.existsByEventId(eventId)) {
                log.info("Alerta de stock bajo duplicada ignorada (concurrencia): tipo={} eventId={} correlacionId={}",
                        tipo, eventId, correlacionId);
                return;
            }
            throw e;
        }
    }

    private String serializarDatos(Object datos) {
        try {
            return objectMapper.writeValueAsString(datos);
        } catch (JsonProcessingException e) {
            return String.valueOf(datos);
        }
    }

    private static String asString(Object value) {
        return value != null ? String.valueOf(value) : null;
    }

    private static Integer asInt(Object value) {
        return (value instanceof Number n) ? n.intValue() : null;
    }
}
