package com.payrecon.order.api.dto

import java.time.Instant

data class PlaceOrderResponse(
    val orderNo: String,
    val totalAmount: Long,
    val itemCount: Int,
    val placedAt: Instant,
)
