package com.payrecon.order.api.dto

import com.payrecon.order.application.OrderLine
import com.payrecon.order.application.PlaceOrderCommand
import jakarta.validation.Valid
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.NotEmpty
import jakarta.validation.constraints.Pattern
import jakarta.validation.constraints.Positive
import jakarta.validation.constraints.Size

data class PlaceOrderRequest(
    @field:Positive(message = "sellerId는 양수여야 합니다.")
    val sellerId: Long,

    @field:Positive(message = "customerId는 양수여야 합니다.")
    val customerId: Long,

    @field:NotBlank(message = "currency는 필수입니다.")
    @field:Pattern(regexp = "^[A-Z]{3}$", message = "currency는 대문자 3자리여야 합니다. 예: KRW")
    val currency: String,

    @field:Valid
    @field:NotEmpty(message = "주문 라인이 최소 1개 필요합니다.")
    @field:Size(max = 50, message = "한 주문의 라인은 50개까지 가능합니다.")
    val lines: List<PlaceOrderLineRequest>,
) {
    fun toCommand(): PlaceOrderCommand = PlaceOrderCommand(
        sellerId = sellerId,
        customerId = customerId,
        currency = currency,
        lines = lines.map { line ->
            OrderLine(
                productId = line.productId,
                quantity = line.quantity,
                unitPrice = line.unitPrice,
            )
        },
    )
}

data class PlaceOrderLineRequest(
    @field:Positive(message = "productId는 양수여야 합니다.")
    val productId: Long,

    @field:Positive(message = "quantity는 1 이상이어야 합니다.")
    val quantity: Int,

    @field:Positive(message = "unitPrice는 0보다 커야 합니다.")
    val unitPrice: Long,
)
