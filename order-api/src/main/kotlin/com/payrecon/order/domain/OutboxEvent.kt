package com.payrecon.order.domain

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Index
import jakarta.persistence.Table
import java.time.Instant
import java.util.UUID

/**
 * 트랜잭셔널 아웃박스. 주문 저장과 같은 트랜잭션에서 기록되고,
 * 별도 스케줄러(OutboxPublisher)가 Kafka로 내보낸 뒤 PUBLISHED로 바꾼다.
 */
@Entity
@Table(
    name = "outbox_event",
    indexes = [Index(name = "ix_outbox_event_status_id", columnList = "status,id")],
)
class OutboxEvent(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "event_id", nullable = false, unique = true)
    var eventId: UUID,

    @Column(name = "aggregate_type", nullable = false, length = 40)
    var aggregateType: String,

    @Column(name = "aggregate_id", nullable = false, length = 64)
    var aggregateId: String,

    @Column(name = "event_type", nullable = false, length = 60)
    var eventType: String,

    @Column(name = "payload", nullable = false, columnDefinition = "text")
    var payload: String,

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    var status: OutboxStatus = OutboxStatus.PENDING,

    @Column(name = "attempt_count", nullable = false)
    var attemptCount: Int = 0,

    @Column(name = "last_error", columnDefinition = "text")
    var lastError: String? = null,

    @Column(name = "occurred_at", nullable = false)
    var occurredAt: Instant,

    @Column(name = "published_at")
    var publishedAt: Instant? = null,
) {
    fun markPublished(publishedAt: Instant) {
        if (status == OutboxStatus.PUBLISHED) {
            return
        }
        status = OutboxStatus.PUBLISHED
        this.publishedAt = publishedAt
    }

    /**
     * 발행 실패. 재시도 한도를 넘으면 DEAD로 두어 폴링이 계속 같은 이벤트를 붙잡지 않게 한다.
     * DEAD는 대사 배치가 아니라 운영자가 확인할 대상이다.
     */
    fun markFailed(error: String, maxAttempts: Int) {
        attemptCount += 1
        lastError = error.take(1_000)
        if (attemptCount >= maxAttempts) {
            status = OutboxStatus.DEAD
        }
    }
}

enum class OutboxStatus {
    PENDING,
    PUBLISHED,
    DEAD,
}
