package com.tricore.pedidos.infra;

import com.tricore.pedidos.domain.AlertaStock;
import com.tricore.pedidos.repository.AlertaStockRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * Consumidor del Servicio A: alertas de stock bajo publicadas por el Servicio B.
 * Efecto de negocio real: persiste la alerta en BD propia.
 */
@Component
public class StockBajoListener {

    private static final Logger log = LoggerFactory.getLogger(StockBajoListener.class);

    private final AlertaStockRepository alertaStockRepository;

    public StockBajoListener(AlertaStockRepository alertaStockRepository) {
        this.alertaStockRepository = alertaStockRepository;
    }

    @RabbitListener(queues = "java.stock_bajo")
    public void onStockBajo(Map<String, Object> evento) {
        // Los campos de negocio viajan dentro de "datos" (contrato de eventos).
        Object datos = evento.get("datos");
        Map<?, ?> d = (datos instanceof Map<?, ?> m) ? m : evento;
        String sku = String.valueOf(d.get("sku"));
        Integer stock = asInt(d.get("stock"));
        Integer minimo = asInt(d.get("stockMinimo"));
        alertaStockRepository.save(new AlertaStock(sku, stock, minimo));
        log.warn("Alerta de stock bajo recibida: sku={} stock={} minimo={}", sku, stock, minimo);
    }

    private static Integer asInt(Object value) {
        return (value instanceof Number n) ? n.intValue() : null;
    }
}
