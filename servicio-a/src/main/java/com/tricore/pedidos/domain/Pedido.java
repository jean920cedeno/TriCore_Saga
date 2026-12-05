package com.tricore.pedidos.domain;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Entity
@Table(name = "pedidos")
public class Pedido {

    @Id
    private UUID id;

    @Column(nullable = false)
    private String clienteId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private EstadoPedido estado;

    @Column(name = "reserva_id")
    private UUID reservaId;

    @Column(name = "pago_id")
    private UUID pagoId;

    @Column(name = "motivo_fallo", length = 500)
    private String motivoFallo;

    @Column(nullable = false)
    private LocalDateTime creadoEn;

    private LocalDateTime actualizadoEn;

    @OneToMany(cascade = CascadeType.ALL, orphanRemoval = true, fetch = FetchType.EAGER)
    @JoinColumn(name = "pedido_id")
    private List<PedidoItem> items = new ArrayList<>();

    protected Pedido() {
    }

    public Pedido(String clienteId) {
        this.id = UUID.randomUUID();
        this.clienteId = clienteId;
        this.estado = EstadoPedido.PENDIENTE;
        this.creadoEn = LocalDateTime.now();
        this.actualizadoEn = this.creadoEn;
    }

    public void cambiarEstado(EstadoPedido nuevo, String motivo) {
        this.estado = nuevo;
        this.motivoFallo = motivo;
        this.actualizadoEn = LocalDateTime.now();
    }

    public void asignarReserva(UUID reservaId) {
        this.reservaId = reservaId;
        this.actualizadoEn = LocalDateTime.now();
    }

    public void asignarPago(UUID pagoId) {
        this.pagoId = pagoId;
        this.actualizadoEn = LocalDateTime.now();
    }

    public UUID getId() {
        return id;
    }

    public String getClienteId() {
        return clienteId;
    }

    public EstadoPedido getEstado() {
        return estado;
    }

    public UUID getReservaId() {
        return reservaId;
    }

    public UUID getPagoId() {
        return pagoId;
    }

    public String getMotivoFallo() {
        return motivoFallo;
    }

    public LocalDateTime getCreadoEn() {
        return creadoEn;
    }

    public LocalDateTime getActualizadoEn() {
        return actualizadoEn;
    }

    public List<PedidoItem> getItems() {
        return items;
    }

    public void agregarItem(PedidoItem item) {
        item.setPedido(this);
        this.items.add(item);
    }
}
