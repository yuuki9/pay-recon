package com.payrecon.order.domain.event

import java.time.Instant
import java.util.UUID

/**
 * 주문 생성 이벤트 계약 v1. order-api와 settlement-worker가 각자 이 사본을 갖는다.
 * 정본 스키마는 docs/architecture.md "이벤트 계약"에 있다.
 * 계약을 바꿀 때는 schemaVersion을 올리고 두 모듈을 함께 배포한다.
 */
data class OrderPlaced(
    val eventId: UUID,
    val schemaVersion: Int = 1,
    val orderNo: String,
    val sellerId: Long,
    val customerId: Long,
    val currency: String,
    val totalAmount: Long,
    val itemCount: Int,
    val placedAt: Instant,
) {
    companion object {
        const val TOPIC = "order.placed.v1"
        const val EVENT_TYPE = "OrderPlaced"
    }
}
