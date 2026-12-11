package com.payrecon.order.api

import com.payrecon.order.application.OrderService
import com.payrecon.order.api.dto.PlaceOrderRequest
import com.payrecon.order.api.dto.PlaceOrderResponse
import jakarta.validation.Valid
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/orders")
class OrderController(
    private val orderService: OrderService,
) {
    /**
     * 주문 생성. 응답 201은 "주문이 커밋됐다"는 뜻이지 "정산에 반영됐다"는 뜻이 아니다.
     * 정산 반영 시점은 아웃박스 발행과 소비 지연에 달려 있다.
     */
    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    fun place(@Valid @RequestBody request: PlaceOrderRequest): PlaceOrderResponse {
        val result = orderService.place(request.toCommand())
        return PlaceOrderResponse(
            orderNo = result.orderNo,
            totalAmount = result.totalAmount,
            itemCount = result.itemCount,
            placedAt = result.placedAt,
        )
    }
}
