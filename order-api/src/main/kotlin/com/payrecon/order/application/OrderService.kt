package com.payrecon.order.application

import com.payrecon.order.application.port.OrderRepository
import com.payrecon.order.application.port.OutboxRepository
import com.payrecon.order.domain.Order
import com.payrecon.order.domain.OrderNumbers
import com.payrecon.order.domain.OutboxEvent
import com.payrecon.order.domain.event.OrderPlaced
import com.fasterxml.jackson.databind.ObjectMapper
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Clock
import java.time.Instant
import java.util.UUID

/**
 * 주문 저장과 OrderPlaced 아웃박스 기록을 하나의 트랜잭션으로 묶는다.
 * 이 트랜잭션이 커밋되면 "주문은 있는데 이벤트는 없다"는 상태가 생기지 않는다(커밋 전 실패는 둘 다 롤백).
 * 반대로 커밋 후 발행은 아직 안 됐을 수 있으므로, 소비자는 재처리와 멱등성을 전제로 동작해야 한다.
 */
@Service
class OrderService(
    private val orders: OrderRepository,
    private val outbox: OutboxRepository,
    private val objectMapper: ObjectMapper,
    private val clock: Clock,
) {
    @Transactional
    fun place(command: PlaceOrderCommand): PlaceOrderResult {
        val now: Instant = clock.instant()
        val orderNo = OrderNumbers.newOrderNo(now)
        val totalAmount = command.totalAmount()
        val itemCount = command.itemCount()

        val order = Order(
            orderNo = orderNo,
            sellerId = command.sellerId,
            customerId = command.customerId,
            currency = command.currency,
            totalAmount = totalAmount,
            itemCount = itemCount,
            itemsSnapshot = objectMapper.writeValueAsString(command.lines),
            placedAt = now,
            createdAt = now,
        )
        orders.save(order)

        val event = OrderPlaced(
            eventId = UUID.randomUUID(),
            orderNo = orderNo,
            sellerId = command.sellerId,
            customerId = command.customerId,
            currency = command.currency,
            totalAmount = totalAmount,
            itemCount = itemCount,
            placedAt = now,
        )
        outbox.save(
            OutboxEvent(
                eventId = event.eventId,
                aggregateType = "ORDER",
                aggregateId = orderNo,
                eventType = OrderPlaced.EVENT_TYPE,
                payload = objectMapper.writeValueAsString(event),
                occurredAt = now,
            ),
        )

        return PlaceOrderResult(
            orderNo = orderNo,
            totalAmount = totalAmount,
            itemCount = itemCount,
            placedAt = now,
        )
    }
}
