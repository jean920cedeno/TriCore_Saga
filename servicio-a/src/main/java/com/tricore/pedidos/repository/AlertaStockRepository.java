package com.tricore.pedidos.repository;

import com.tricore.pedidos.domain.AlertaStock;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface AlertaStockRepository extends JpaRepository<AlertaStock, UUID> {

    boolean existsByEventId(String eventId);
}
