package com.payrecon.order.infrastructure.persistence

import com.payrecon.order.application.port.OrderRepository
import com.payrecon.order.application.port.OutboxRepository
import com.payrecon.order.domain.Order
import com.payrecon.order.domain.OutboxEvent
import com.payrecon.order.domain.OutboxStatus
import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Repository

@Repository
class OrderRepositoryAdapter(
    private val delegate: OrderJpaRepository,
) : OrderRepository {
    override fun save(order: Order): Order = delegate.save(order)
}

@Repository
class OutboxRepositoryAdapter(
    private val delegate: OutboxEventJpaRepository,
) : OutboxRepository {
    override fun save(event: OutboxEvent): OutboxEvent = delegate.save(event)

    override fun findPending(limit: Int): List<OutboxEvent> =
        delegate.findByStatusOrderByIdAsc(OutboxStatus.PENDING, PageRequest.of(0, limit))
}
