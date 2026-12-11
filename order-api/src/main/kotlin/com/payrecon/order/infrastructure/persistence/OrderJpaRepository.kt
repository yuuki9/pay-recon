package com.payrecon.order.infrastructure.persistence

import com.payrecon.order.domain.Order
import com.payrecon.order.domain.OutboxEvent
import com.payrecon.order.domain.OutboxStatus
import org.springframework.data.domain.Pageable
import org.springframework.data.jpa.repository.JpaRepository

interface OrderJpaRepository : JpaRepository<Order, Long>

interface OutboxEventJpaRepository : JpaRepository<OutboxEvent, Long> {
    fun findByStatusOrderByIdAsc(status: OutboxStatus, pageable: Pageable): List<OutboxEvent>
}
