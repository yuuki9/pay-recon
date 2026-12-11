package com.payrecon.order.application

import java.time.Instant

data class PlaceOrderResult(
    val orderNo: String,
    val totalAmount: Long,
    val itemCount: Int,
    val placedAt: Instant,
)
