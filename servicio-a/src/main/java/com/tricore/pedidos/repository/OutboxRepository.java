package com.tricore.pedidos.repository;

import com.tricore.pedidos.domain.OutboxEvento;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

public interface OutboxRepository extends JpaRepository<OutboxEvento, UUID> {

    List<OutboxEvento> findByPublicadoEnIsNullOrderByCreadoEnAsc();
}
