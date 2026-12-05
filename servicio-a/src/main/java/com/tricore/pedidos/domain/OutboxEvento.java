package com.tricore.pedidos.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Evento del Outbox: se persiste en la misma transaccion que el cambio de estado
 * del pedido y luego un relay lo publica a RabbitMQ. Garantiza "cambio local y
 * evento" atomicos y recuperacion tras caida del broker.
 */
@Entity
@Table(name = "outbox_eventos")
public class OutboxEvento {

    @Id
    private UUID id;

    @Column(nullable = false)
    private String tipo;

    @Column(nullable = false)
    private String routingKey;

    @Column(nullable = false, columnDefinition = "text")
    private String payload;

    @Column(nullable = false)
    private LocalDateTime creadoEn;

    private LocalDateTime publicadoEn;

    protected OutboxEvento() {
    }

    public OutboxEvento(String tipo, String routingKey, String payload) {
        this.id = UUID.randomUUID();
        this.tipo = tipo;
        this.routingKey = routingKey;
        this.payload = payload;
        this.creadoEn = LocalDateTime.now();
    }

    public UUID getId() {
        return id;
    }

    public String getTipo() {
        return tipo;
    }

    public String getRoutingKey() {
        return routingKey;
    }

    public String getPayload() {
        return payload;
    }

    public LocalDateTime getCreadoEn() {
        return creadoEn;
    }

    public LocalDateTime getPublicadoEn() {
        return publicadoEn;
    }

    public void marcarPublicado() {
        this.publicadoEn = LocalDateTime.now();
    }
}
