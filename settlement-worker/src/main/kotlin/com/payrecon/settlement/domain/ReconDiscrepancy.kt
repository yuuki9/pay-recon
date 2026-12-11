package com.payrecon.settlement.domain

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.time.Instant

/**
 * 대사 불일치 1건. (report_id, order_no, discrepancy_type) 단위로 한 행이며,
 * 리포트를 재실행하면 그 리포트의 행을 지우고 다시 만든다.
 */
@Entity
@Table(name = "recon_discrepancy")
class ReconDiscrepancy(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "report_id", nullable = false)
    var reportId: Long,

    @Column(name = "order_no", nullable = false, length = 40)
    var orderNo: String,

    @Enumerated(EnumType.STRING)
    @Column(name = "discrepancy_type", nullable = false, length = 30)
    var discrepancyType: DiscrepancyType,

    @Column(name = "ledger_amount")
    var ledgerAmount: Long? = null,

    @Column(name = "pg_amount")
    var pgAmount: Long? = null,

    @Enumerated(EnumType.STRING)
    @Column(name = "resolution", nullable = false, length = 20)
    var resolution: Resolution,

    @Column(name = "detail", length = 500)
    var detail: String? = null,

    @Column(name = "created_at", nullable = false)
    var createdAt: Instant,
)

enum class DiscrepancyType {
    /** 원장과 PG 금액이 다르다. 돈이 걸린 문제라 자동 보정하지 않는다. */
    AMOUNT_MISMATCH,

    /** 원장에는 있는데 PG 정산 파일에 없다. PG 반영 지연일 수도, 실제 누락일 수도 있다. */
    MISSING_IN_PG,

    /** PG에는 있는데 원장에 없다. 소액 단건이면 자동 보정 대상이 될 수 있다. */
    MISSING_IN_LEDGER,

    /** 같은 주문번호가 PG 파일에 2건 이상 있다. */
    DUPLICATE_IN_PG,

    /** 통화가 다르다. */
    CURRENCY_MISMATCH,
}

enum class Resolution {
    AUTO_CORRECTED,
    MANUAL_REVIEW,
    RESOLVED,
}
