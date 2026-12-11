package com.payrecon.order.application

import com.payrecon.order.application.config.OutboxProperties
import com.payrecon.order.domain.OutboxEvent
import com.payrecon.order.domain.OutboxStatus
import com.payrecon.order.support.InMemoryOutboxRepository
import com.payrecon.order.support.RecordingEventPublisher
import com.payrecon.order.support.fixedClock
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class OutboxPublisherTest {
    private val outbox = InMemoryOutboxRepository()
    private val publisher = RecordingEventPublisher()
    private val properties = OutboxProperties(topic = "order.placed.v1", batchSize = 10, maxAttempts = 3)
    private val clock = fixedClock()
    private val sut = OutboxPublisher(outbox, publisher, properties, clock)

    @Test
    fun `발행에 성공하면 PUBLISHED로 바뀌고 파티션 키는 주문번호다`() {
        val event = pendingEvent()
        outbox.save(event)

        sut.publishPending()

        assertThat(publisher.published).hasSize(1)
        assertThat(publisher.published.single().topic).isEqualTo("order.placed.v1")
        assertThat(publisher.published.single().key).isEqualTo("ORD-20261211-AAAABBBB")
        assertThat(outbox.saved.single().status).isEqualTo(OutboxStatus.PUBLISHED)
        assertThat(outbox.saved.single().publishedAt).isEqualTo(clock.instant())
    }

    @Test
    fun `발행에 실패하면 PENDING으로 남고 시도 횟수가 오르며 예외는 밖으로 새지 않는다`() {
        publisher.failure = IllegalStateException("broker unavailable")
        outbox.save(pendingEvent())

        sut.publishPending()

        val stored = outbox.saved.single()
        assertThat(stored.status).isEqualTo(OutboxStatus.PENDING)
        assertThat(stored.attemptCount).isEqualTo(1)
        assertThat(stored.lastError).contains("broker unavailable")
        assertThat(stored.publishedAt).isNull()
    }

    @Test
    fun `재시도 한도를 넘기면 DEAD로 두어 폴링이 같은 이벤트를 계속 잡지 않게 한다`() {
        publisher.failure = IllegalStateException("broker unavailable")
        val event = pendingEvent()
        event.attemptCount = 2
        outbox.save(event)

        sut.publishPending()

        assertThat(outbox.saved.single().status).isEqualTo(OutboxStatus.DEAD)
        assertThat(outbox.findPending(10)).isEmpty()
    }

    private fun pendingEvent() = OutboxEvent(
        eventId = UUID.fromString("00000000-0000-0000-0000-000000000001"),
        aggregateType = "ORDER",
        aggregateId = "ORD-20261211-AAAABBBB",
        eventType = "OrderPlaced",
        payload = """{"eventId":"00000000-0000-0000-0000-000000000001"}""",
        occurredAt = Instant.parse("2026-12-11T01:00:00Z"),
    )
}
