package com.payrecon.order.support

import com.payrecon.order.application.port.EventPublisher
import com.payrecon.order.application.port.OrderRepository
import com.payrecon.order.application.port.OutboxRepository
import com.payrecon.order.domain.Order
import com.payrecon.order.domain.OutboxEvent
import com.payrecon.order.domain.OutboxStatus
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset

/** 단위 테스트용 가짜 저장소. DB 없이 서비스 로직만 검증한다. */
class InMemoryOrderRepository : OrderRepository {
    val saved = mutableListOf<Order>()
    private var sequence = 0L

    override fun save(order: Order): Order {
        if (order.id == null) {
            sequence += 1
            order.id = sequence
        }
        saved += order
        return order
    }
}

class InMemoryOutboxRepository : OutboxRepository {
    val saved = mutableListOf<OutboxEvent>()

    /** 일괄 갱신 호출 기록. "성공분을 한 번의 UPDATE 로 바꿨는지"를 검증하는 데 쓴다. */
    val publishedBatches = mutableListOf<List<Long>>()

    private var sequence = 0L

    override fun save(event: OutboxEvent): OutboxEvent {
        val index = saved.indexOfFirst { it.eventId == event.eventId }
        if (index >= 0) {
            saved[index] = event
        } else {
            sequence += 1
            event.id = sequence
            saved += event
        }
        return event
    }

    override fun saveAll(events: List<OutboxEvent>): List<OutboxEvent> = events.map { save(it) }

    override fun markPublished(ids: List<Long>, publishedAt: Instant) {
        publishedBatches += ids.toList()
        saved.filter { it.id in ids }.forEach { it.markPublished(publishedAt) }
    }

    override fun findPending(limit: Int): List<OutboxEvent> =
        saved.filter { it.status == OutboxStatus.PENDING }
            .sortedBy { it.id }
            .take(limit)
}

class RecordingEventPublisher : EventPublisher {
    val published = mutableListOf<PublishedMessage>()

    /** 모든 건을 실패시킨다(브로커 전면 장애). */
    var failure: Exception? = null

    /** 특정 파티션 키만 실패시킨다(부분 실패). */
    val keyFailures = mutableMapOf<String, Exception>()

    override fun publish(topic: String, key: String, payload: String) {
        keyFailures[key]?.let { throw it }
        failure?.let { throw it }
        published += PublishedMessage(topic, key, payload)
    }
}

data class PublishedMessage(val topic: String, val key: String, val payload: String)

fun fixedClock(instant: String = "2026-12-10T15:00:00Z"): Clock =
    Clock.fixed(Instant.parse(instant), ZoneOffset.UTC)
