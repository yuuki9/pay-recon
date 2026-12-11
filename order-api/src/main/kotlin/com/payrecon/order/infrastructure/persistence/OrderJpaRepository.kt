package com.payrecon.order.infrastructure.persistence

import com.payrecon.order.domain.Order
import com.payrecon.order.domain.OutboxEvent
import com.payrecon.order.domain.OutboxStatus
import org.springframework.data.domain.Pageable
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import java.time.Instant

interface OrderJpaRepository : JpaRepository<Order, Long>

interface OutboxEventJpaRepository : JpaRepository<OutboxEvent, Long> {
    fun findByStatusOrderByIdAsc(status: OutboxStatus, pageable: Pageable): List<OutboxEvent>

    /**
     * 배치 발행 성공분의 상태를 한 번의 UPDATE 로 바꾼다.
     * `status = :pending` 조건을 다시 걸어, 조회와 갱신 사이에 다른 폴러가 먼저 처리한 행은 건드리지 않는다.
     */
    @Modifying(clearAutomatically = true)
    @Query(
        "update OutboxEvent e set e.status = :published, e.publishedAt = :publishedAt " +
            "where e.id in :ids and e.status = :pending",
    )
    fun markPublished(
        ids: List<Long>,
        published: OutboxStatus,
        publishedAt: Instant,
        pending: OutboxStatus,
    ): Int
}
