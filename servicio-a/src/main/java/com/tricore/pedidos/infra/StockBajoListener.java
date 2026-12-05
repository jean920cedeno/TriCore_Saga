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
        Map<String, Object> d = (datos instanceof Map) ? (Map<String, Object>) datos : evento;
        String sku = String.valueOf(d.get("sku"));
        Integer stock = ((Number) d.get("stock")).intValue();
        Integer minimo = ((Number) d.get("stockMinimo")).intValue();
        alertaStockRepository.save(new AlertaStock(sku, stock, minimo));
        log.warn("Alerta de stock bajo recibida: sku={} stock={} minimo={}", sku, stock, minimo);
    }
}
