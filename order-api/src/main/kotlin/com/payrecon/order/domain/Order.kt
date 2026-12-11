package com.payrecon.order.domain

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import jakarta.persistence.UniqueConstraint
import jakarta.persistence.Version
import java.time.Instant

/**
 * 주문. 금액은 KRW 정수 원 단위(Long)로 다룬다.
 * 주문 라인은 이 과제 범위에서 order_line 테이블로 정규화하지 않고 스냅샷 JSON으로 보관한다.
 * (docs/architecture.md "의도적으로 하지 않은 것" 참고)
 */
@Entity
@Table(
    name = "orders",
    uniqueConstraints = [UniqueConstraint(name = "uk_orders_order_no", columnNames = ["order_no"])],
)
class Order(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "order_no", nullable = false, length = 40)
    var orderNo: String,

    @Column(name = "seller_id", nullable = false)
    var sellerId: Long,

    @Column(name = "customer_id", nullable = false)
    var customerId: Long,

    @Column(name = "currency", nullable = false, length = 3)
    var currency: String,

    @Column(name = "total_amount", nullable = false)
    var totalAmount: Long,

    @Column(name = "item_count", nullable = false)
    var itemCount: Int,

    @Column(name = "items_snapshot", nullable = false, columnDefinition = "text")
    var itemsSnapshot: String,

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    var status: OrderStatus = OrderStatus.PLACED,

    @Column(name = "placed_at", nullable = false)
    var placedAt: Instant,

    @Column(name = "created_at", nullable = false)
    var createdAt: Instant,

    @Version
    @Column(name = "version", nullable = false)
    var version: Long = 0,
) {
    fun cancel() {
        require(status == OrderStatus.PLACED) { "PLACED 상태의 주문만 취소할 수 있다. 현재: $status" }
        status = OrderStatus.CANCELLED
    }
}

enum class OrderStatus {
    PLACED,
    CANCELLED,
}
