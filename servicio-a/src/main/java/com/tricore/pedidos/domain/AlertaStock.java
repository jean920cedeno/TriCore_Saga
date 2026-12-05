package com.tricore.pedidos.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.LocalDateTime;
import java.util.UUID;

@Entity
@Table(name = "alertas_stock")
public class AlertaStock {

    @Id
    private UUID id;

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

    public AlertaStock(String sku, Integer stock, Integer stockMinimo) {
        this.id = UUID.randomUUID();
        this.sku = sku;
        this.stock = stock;
        this.stockMinimo = stockMinimo;
        this.recibidoEn = LocalDateTime.now();
    }
}
