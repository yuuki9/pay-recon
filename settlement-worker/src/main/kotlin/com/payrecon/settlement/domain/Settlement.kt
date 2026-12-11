package com.payrecon.settlement.domain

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
import java.time.LocalDate

/**
 * 일별 셀러 정산 집계. (seller_id, settlement_date, currency) 단위로 한 행이다.
 * 집계는 증분(delta)으로 누적하므로 이벤트 순서가 뒤바뀌어도 합계는 같다.
 * 순서가 문제되는 것은 주문 상태 전이(취소 등)이고, 그건 order-api가 소유한다.
 */
@Entity
@Table(
    name = "settlement",
    uniqueConstraints = [UniqueConstraint(name = "uk_settlement_seller_date", columnNames = ["seller_id", "settlement_date", "currency"])],
)
class Settlement(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "seller_id", nullable = false)
    var sellerId: Long,

    @Column(name = "settlement_date", nullable = false)
    var settlementDate: LocalDate,

    @Column(name = "currency", nullable = false, length = 3)
    var currency: String,

    @Column(name = "gross_amount", nullable = false)
    var grossAmount: Long = 0,

    @Column(name = "fee_amount", nullable = false)
    var feeAmount: Long = 0,

    @Column(name = "net_amount", nullable = false)
    var netAmount: Long = 0,

    @Column(name = "order_count", nullable = false)
    var orderCount: Int = 0,

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    var status: SettlementStatus = SettlementStatus.OPEN,

    @Version
    @Column(name = "version", nullable = false)
    var version: Long = 0,
) {
    fun addSale(amount: Long, fee: Long) {
        require(status == SettlementStatus.OPEN) { "OPEN 상태의 정산만 집계할 수 있다. 현재: $status" }
        require(amount >= 0) { "매출 금액은 0 이상이어야 한다. 입력값: $amount" }
        require(fee >= 0) { "수수료는 0 이상이어야 한다. 입력값: $fee" }
        grossAmount += amount
        feeAmount += fee
        netAmount += amount - fee
        orderCount += 1
    }

    fun confirm() {
        require(status == SettlementStatus.OPEN) { "OPEN 상태의 정산만 확정할 수 있다. 현재: $status" }
        status = SettlementStatus.CONFIRMED
    }

    fun markPaid() {
        require(status == SettlementStatus.CONFIRMED) { "확정된 정산만 지급 처리할 수 있다. 현재: $status" }
        status = SettlementStatus.PAID
    }
}

enum class SettlementStatus {
    OPEN,
    CONFIRMED,
    PAID,
}
