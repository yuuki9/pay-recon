package com.payrecon.order.infrastructure.persistence

import com.payrecon.order.application.port.OrderRepository
import com.payrecon.order.application.port.OutboxRepository
import com.payrecon.order.domain.Order
import com.payrecon.order.domain.OutboxEvent
import com.payrecon.order.domain.OutboxStatus
import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Repository
import org.springframework.transaction.annotation.Transactional
import java.time.Instant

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

    override fun saveAll(events: List<OutboxEvent>): List<OutboxEvent> = delegate.saveAll(events)

    /** 발행 성공분 일괄 갱신. 조건부 UPDATE 한 번이라 배치가 커도 왕복은 1회다. */
    @Transactional
    override fun markPublished(ids: List<Long>, publishedAt: Instant) {
        if (ids.isEmpty()) {
            return
        }
        delegate.markPublished(
            ids = ids,
            published = OutboxStatus.PUBLISHED,
            publishedAt = publishedAt,
            pending = OutboxStatus.PENDING,
        )
    }

    override fun findPending(limit: Int): List<OutboxEvent> =
        delegate.findByStatusOrderByIdAsc(OutboxStatus.PENDING, PageRequest.of(0, limit))
}
