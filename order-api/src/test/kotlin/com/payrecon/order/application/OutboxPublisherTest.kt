package com.payrecon.order.application

import com.payrecon.order.application.config.OutboxProperties
import com.payrecon.order.application.port.EventPublisher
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
    fun `배치 전건이 성공하면 성공분을 한 번의 갱신으로 모두 PUBLISHED로 만든다`() {
        repeat(5) { index -> outbox.save(pendingEvent(index)) }

        sut.publishPending()

        assertThat(publisher.published).hasSize(5)
        assertThat(outbox.saved).allMatch { it.status == OutboxStatus.PUBLISHED }
        assertThat(outbox.saved).allMatch { it.publishedAt == clock.instant() }
        // 이벤트마다 save() 하지 않고 성공분 전체를 한 번의 UPDATE 로 모아 갱신한다.
        assertThat(outbox.publishedBatches).hasSize(1)
        assertThat(outbox.publishedBatches.single()).hasSize(5)
    }

    @Test
    fun `한 배치는 설정한 크기만큼만 읽고 나머지는 다음 폴링에서 처리한다`() {
        val small = OutboxProperties(topic = "order.placed.v1", batchSize = 2, maxAttempts = 3)
        val poller = OutboxPublisher(outbox, publisher, small, clock)
        repeat(3) { index -> outbox.save(pendingEvent(index)) }

        poller.publishPending()

        assertThat(publisher.published).hasSize(2)
        assertThat(outbox.saved.count { it.status == OutboxStatus.PENDING }).isEqualTo(1)

        poller.publishPending()

        assertThat(publisher.published).hasSize(3)
        assertThat(outbox.saved).allMatch { it.status == OutboxStatus.PUBLISHED }
    }

    @Test
    fun `일부만 실패하면 실패분만 PENDING으로 남고 다음 폴링에서 그것만 재시도한다`() {
        outbox.save(pendingEvent(0, aggregateSuffix = "AAA"))
        outbox.save(pendingEvent(1, aggregateSuffix = "BBB"))
        publisher.keyFailures["ORD-20261211-BBB"] = IllegalStateException("broker unavailable")

        sut.publishPending()

        assertThat(publisher.published.map { it.key }).containsExactly("ORD-20261211-AAA")
        val succeeded = outbox.saved.single { it.aggregateId == "ORD-20261211-AAA" }
        val failed = outbox.saved.single { it.aggregateId == "ORD-20261211-BBB" }
        assertThat(succeeded.status).isEqualTo(OutboxStatus.PUBLISHED)
        assertThat(failed.status).isEqualTo(OutboxStatus.PENDING)
        assertThat(failed.attemptCount).isEqualTo(1)
        assertThat(failed.lastError).contains("broker unavailable")
        assertThat(failed.publishedAt).isNull()

        publisher.keyFailures.clear()
        sut.publishPending()

        // 이미 PUBLISHED 인 이벤트는 다시 발행하지 않고, 실패했던 1건만 재시도한다.
        assertThat(publisher.published.map { it.key })
            .containsExactly("ORD-20261211-AAA", "ORD-20261211-BBB")
        assertThat(outbox.saved).allMatch { it.status == OutboxStatus.PUBLISHED }
    }

    @Test
    fun `발행이 끝나기 전에는 상태를 PUBLISHED로 바꾸지 않는다`() {
        val observed = mutableListOf<OutboxStatus>()
        val observing = object : EventPublisher {
            override fun publish(topic: String, key: String, payload: String) {
                // 발행 시점의 DB 상태. 여기서 PUBLISHED 가 보이면 "발행 전 상태 변경"이고 유실 경로다.
                observed += outbox.saved.single().status
            }
        }
        val poller = OutboxPublisher(outbox, observing, properties, clock)
        outbox.save(pendingEvent())

        poller.publishPending()

        assertThat(observed).containsExactly(OutboxStatus.PENDING)
        assertThat(outbox.saved.single().status).isEqualTo(OutboxStatus.PUBLISHED)
    }

    @Test
    fun `발행할 이벤트가 없으면 아무것도 하지 않는다`() {
        sut.publishPending()

        assertThat(publisher.published).isEmpty()
        assertThat(outbox.publishedBatches).isEmpty()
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

    private fun pendingEvent(
        index: Int = 0,
        aggregateSuffix: String = "AAAABBBB",
    ) = OutboxEvent(
        eventId = UUID.fromString("00000000-0000-0000-0000-0000000000%02d".format(index + 1)),
        aggregateType = "ORDER",
        aggregateId = "ORD-20261211-$aggregateSuffix",
        eventType = "OrderPlaced",
        payload = """{"eventId":"00000000-0000-0000-0000-0000000000%02d"}""".format(index + 1),
        occurredAt = Instant.parse("2026-12-11T01:00:00Z"),
    )
}
