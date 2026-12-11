package com.payrecon.settlement.domain.event

import java.time.Instant
import java.util.UUID

/**
 * order-api의 OrderPlaced와 같은 계약(스키마 v1). 두 모듈이 각자 사본을 갖는다.
 * 정본은 docs/architecture.md "이벤트 계약"이며, 바꿀 때는 schemaVersion을 올리고 두 모듈을 함께 배포한다.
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
    }
}
