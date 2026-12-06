package com.tricore.pedidos.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.LocalDateTime;
import java.util.Objects;
import java.util.UUID;

@Entity
@Table(name = "alertas_stock")
public class AlertaStock {

    @Id
    private UUID id;

    @Column(name = "event_id", unique = true, length = 64)
    private String eventId;

    @Column(length = 64)
    private String tipo;

    @Column(length = 64)
    private String fecha;

    @Column(name = "correlacion_id", length = 64)
    private String correlacionId;

    @Column(columnDefinition = "text")
    private String datos;

    @Column(nullable = false)
    private String sku;

    @Column(nullable = false)
    private Integer stock;

    @Column(nullable = false)
    private Integer stockMinimo;

    @Column(nullable = false)
    private LocalDateTime recibidoEn;

    protected AlertaStock() {
    }

    public AlertaStock(String eventId, String tipo, String fecha, String correlacionId,
                       String datos, String sku, Integer stock, Integer stockMinimo) {
        this.id = UUID.randomUUID();
        this.eventId = Objects.requireNonNull(eventId, "eventId no puede ser nulo");
        this.tipo = Objects.requireNonNull(tipo, "tipo no puede ser nulo");
        this.fecha = fecha;
        this.correlacionId = correlacionId;
        this.datos = datos;
        this.sku = sku;
        this.stock = stock;
        this.stockMinimo = stockMinimo;
        this.recibidoEn = LocalDateTime.now();
    }

    public UUID getId() {
        return id;
    }

    public String getEventId() {
        return eventId;
    }

    public String getTipo() {
        return tipo;
    }

    public String getFecha() {
        return fecha;
    }

    public String getCorrelacionId() {
        return correlacionId;
    }

    public String getDatos() {
        return datos;
    }

    public String getSku() {
        return sku;
    }

    public Integer getStock() {
        return stock;
    }

    public Integer getStockMinimo() {
        return stockMinimo;
    }

    public LocalDateTime getRecibidoEn() {
        return recibidoEn;
    }
}
