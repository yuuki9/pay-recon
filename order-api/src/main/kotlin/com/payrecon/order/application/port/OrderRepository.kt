package com.payrecon.order.application.port

import com.payrecon.order.domain.Order

interface OrderRepository {
    fun save(order: Order): Order
}
