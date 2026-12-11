package com.payrecon.settlement.domain

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import jakarta.persistence.UniqueConstraint
import java.time.Instant
import java.util.UUID

/**
 * 멱등 기록. (consumer_group, event_id) 유니크 제약이 중복 소비를 막는 실제 장치다.
 *
 * "처리 완료"를 정산 반영과 같은 트랜잭션에서 기록한다.
 * 따로 커밋하면 정산은 롤백되고 플래그만 남아 이벤트가 영영 사라지거나, 반대로 플래그가 없어
 * 같은 이벤트를 두 번 반영하는 두 가지 사고가 모두 가능해진다.
 */
@Entity
@Table(
    name = "processed_event",
    uniqueConstraints = [UniqueConstraint(name = "uk_processed_event_group_event", columnNames = ["consumer_group", "event_id"])],
)
class ProcessedEvent(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "consumer_group", nullable = false, length = 80)
    var consumerGroup: String,

    @Column(name = "event_id", nullable = false)
    var eventId: UUID,

    /** 장애 때 어떤 주문이었는지 바로 보기 위한 역추적 컬럼. */
    @Column(name = "order_no", nullable = false, length = 40)
    var orderNo: String,

    @Column(name = "processed_at", nullable = false)
    var processedAt: Instant,

    /** 멱등키 보관 기한. 이 기간을 넘겨 재배달되는 이벤트는 중복으로 걸러지지 않는다(ADR 0002). */
    @Column(name = "expires_at", nullable = false)
    var expiresAt: Instant,
)
