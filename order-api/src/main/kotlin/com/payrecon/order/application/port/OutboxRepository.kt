package com.payrecon.order.application.port

import com.payrecon.order.domain.OutboxEvent

interface OutboxRepository {
    fun save(event: OutboxEvent): OutboxEvent
    fun findPending(limit: Int): List<OutboxEvent>
}
