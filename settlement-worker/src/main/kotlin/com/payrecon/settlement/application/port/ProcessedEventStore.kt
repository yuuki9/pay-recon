package com.payrecon.settlement.application.port

import com.payrecon.settlement.domain.ProcessedEvent
import java.time.Instant
import java.util.UUID

interface ProcessedEventStore {
    fun exists(consumerGroup: String, eventId: UUID): Boolean

    /**
     * 처리 표시를 남긴다. 같은 (consumerGroup, eventId)가 이미 있으면 유니크 제약 위반이 나고,
     * 그 예외는 트랜잭션 전체를 롤백시킨다(리스너가 중복으로 보고 ack).
     */
    fun mark(consumerGroup: String, eventId: UUID, orderNo: String, processedAt: Instant): ProcessedEvent

    /** TTL 지난 멱등키 정리. 지운 개수를 돌려준다. */
    fun deleteExpired(now: Instant): Int
}
