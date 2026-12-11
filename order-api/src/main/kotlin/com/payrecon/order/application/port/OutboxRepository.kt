package com.payrecon.order.application.port

import com.payrecon.order.domain.OutboxEvent
import java.time.Instant

interface OutboxRepository {
    fun save(event: OutboxEvent): OutboxEvent
    fun saveAll(events: List<OutboxEvent>): List<OutboxEvent>

    /**
     * 발행에 성공한 이벤트들의 상태를 한 번의 UPDATE 로 PUBLISHED 로 바꾼다.
     * 상태가 아직 PENDING 인 행만 바꾸므로, 그 사이 다른 폴러가 같은 이벤트를 처리했다면 덮어쓰지 않는다.
     */
    fun markPublished(ids: List<Long>, publishedAt: Instant)

    fun findPending(limit: Int): List<OutboxEvent>
}
