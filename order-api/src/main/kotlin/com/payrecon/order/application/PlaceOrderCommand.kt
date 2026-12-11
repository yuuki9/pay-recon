package com.payrecon.order.application

/** 주문 생성 명령. 클라이언트가 보낸 값을 검증한 뒤 서비스로 넘긴다. */
data class PlaceOrderCommand(
    val sellerId: Long,
    val customerId: Long,
    val currency: String,
    val lines: List<OrderLine>,
) {
    init {
        require(sellerId > 0) { "sellerId는 양수여야 한다." }
        require(customerId > 0) { "customerId는 양수여야 한다." }
        require(currency.length == 3) { "currency는 ISO 4217 3자리여야 한다." }
        require(lines.isNotEmpty()) { "주문 라인이 최소 1개 필요하다." }
    }

    /** 금액은 항상 서버가 합산한다. 클라이언트가 보낸 합계를 신뢰하지 않는다. */
    fun totalAmount(): Long = lines.sumOf { line -> line.unitPrice * line.quantity }

    fun itemCount(): Int = lines.sumOf { line -> line.quantity }
}

data class OrderLine(
    val productId: Long,
    val quantity: Int,
    val unitPrice: Long,
) {
    init {
        require(productId > 0) { "productId는 양수여야 한다." }
        require(quantity in 1..99) { "quantity는 1~99여야 한다. 입력값: $quantity" }
        require(unitPrice >= 0) { "unitPrice는 0 이상이어야 한다. 입력값: $unitPrice" }
    }
}
