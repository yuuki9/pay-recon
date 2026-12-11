package com.payrecon.order.application

import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.payrecon.order.domain.OutboxStatus
import com.payrecon.order.domain.event.OrderPlaced
import com.payrecon.order.support.InMemoryOrderRepository
import com.payrecon.order.support.InMemoryOutboxRepository
import com.payrecon.order.support.fixedClock
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class OrderServiceTest {
    // 운영에서는 Spring Boot가 JavaTimeModule이 등록된 ObjectMapper를 주입한다. 테스트도 같은 직렬화를 쓴다.
    private val objectMapper = jacksonObjectMapper().registerModule(JavaTimeModule())
    private val orders = InMemoryOrderRepository()
    private val outbox = InMemoryOutboxRepository()
    private val service = OrderService(orders, outbox, objectMapper, fixedClock())

    @Test
    fun `주문 저장과 아웃박스 기록이 한 번의 호출로 함께 일어난다`() {
        val result = service.place(command())

        assertThat(orders.saved).hasSize(1)
        assertThat(outbox.saved).hasSize(1)

        val outboxEvent = outbox.saved.single()
        assertThat(outboxEvent.status).isEqualTo(OutboxStatus.PENDING)
        assertThat(outboxEvent.aggregateId).isEqualTo(result.orderNo)
        assertThat(outboxEvent.eventType).isEqualTo(OrderPlaced.EVENT_TYPE)

        val payload: OrderPlaced = objectMapper.readValue(outboxEvent.payload)
        assertThat(payload.orderNo).isEqualTo(result.orderNo)
        assertThat(payload.totalAmount).isEqualTo(19_800L)
        assertThat(payload.sellerId).isEqualTo(7L)
        assertThat(payload.eventId).isEqualTo(outboxEvent.eventId)
    }

    @Test
    fun `합계 금액은 클라이언트 값이 아니라 라인에서 서버가 계산한다`() {
        val result = service.place(command())

        assertThat(result.totalAmount).isEqualTo(19_800L)
        assertThat(result.itemCount).isEqualTo(3)
    }

    @Test
    fun `수량이 0인 라인이 있으면 주문도 아웃박스도 남지 않는다`() {
        assertThatThrownBy {
            service.place(
                PlaceOrderCommand(
                    sellerId = 7L,
                    customerId = 42L,
                    currency = "KRW",
                    lines = listOf(OrderLine(productId = 1001L, quantity = 0, unitPrice = 9_900L)),
                ),
            )
        }.isInstanceOf(IllegalArgumentException::class.java)

        assertThat(orders.saved).isEmpty()
        assertThat(outbox.saved).isEmpty()
    }

    private fun command() = PlaceOrderCommand(
        sellerId = 7L,
        customerId = 42L,
        currency = "KRW",
        lines = listOf(
            OrderLine(productId = 1001L, quantity = 2, unitPrice = 9_900L),
            OrderLine(productId = 2002L, quantity = 1, unitPrice = 0L),
        ),
    )
}
