package com.payrecon.settlement.domain

/**
 * 원장 스냅샷과 PG 정산 행을 주문번호로 맞춰보는 순수 함수.
 * DB·Kafka·파일 접근이 없어 단위 테스트로 모든 분기(금액 불일치/누락/중복/통화)를 덮을 수 있다.
 */
object ReconciliationMatcher {
    fun match(ledger: List<LedgerSnapshot>, pgRows: List<PgSettlementRow>): MatchResult {
        val pgByOrder = pgRows.groupBy { it.orderNo }
        val ledgerByOrder = ledger.associateBy { it.orderNo }
        val discrepancies = mutableListOf<DetectedDiscrepancy>()
        var matched = 0

        for (snapshot in ledger) {
            val discrepancy = compareWithPg(snapshot, pgByOrder[snapshot.orderNo])
            if (discrepancy == null) {
                matched += 1
            } else {
                discrepancies += discrepancy
            }
        }

        for ((orderNo, group) in pgByOrder) {
            if (!ledgerByOrder.containsKey(orderNo)) {
                discrepancies += pgOnlyDiscrepancy(orderNo, group)
            }
        }

        return MatchResult(
            matchedCount = matched,
            discrepancies = discrepancies.sortedWith(compareBy({ it.type.ordinal }, { it.orderNo })),
        )
    }

    /** 원장 스냅샷 하나를 같은 주문번호의 PG 행들과 비교한다. 일치하면 null. */
    private fun compareWithPg(
        snapshot: LedgerSnapshot,
        pgGroup: List<PgSettlementRow>?,
    ): DetectedDiscrepancy? = when {
        pgGroup == null -> DetectedDiscrepancy(
            orderNo = snapshot.orderNo,
            type = DiscrepancyType.MISSING_IN_PG,
            ledgerAmount = snapshot.amount,
            pgAmount = null,
            detail = "원장에만 존재",
        )

        pgGroup.size > 1 -> DetectedDiscrepancy(
            orderNo = snapshot.orderNo,
            type = DiscrepancyType.DUPLICATE_IN_PG,
            ledgerAmount = snapshot.amount,
            pgAmount = pgGroup.sumOf { it.amount },
            detail = "PG 파일에 ${pgGroup.size}건",
        )

        pgGroup.single().currency != snapshot.currency -> DetectedDiscrepancy(
            orderNo = snapshot.orderNo,
            type = DiscrepancyType.CURRENCY_MISMATCH,
            ledgerAmount = snapshot.amount,
            pgAmount = pgGroup.single().amount,
            detail = "원장 ${snapshot.currency} / PG ${pgGroup.single().currency}",
        )

        pgGroup.single().amount != snapshot.amount -> DetectedDiscrepancy(
            orderNo = snapshot.orderNo,
            type = DiscrepancyType.AMOUNT_MISMATCH,
            ledgerAmount = snapshot.amount,
            pgAmount = pgGroup.single().amount,
            detail = "차액 ${pgGroup.single().amount - snapshot.amount}",
        )

        else -> null
    }

    /** 원장에는 없고 PG 파일에만 있는 주문. 같은 주문이 여러 번 찍혔는지도 함께 본다. */
    private fun pgOnlyDiscrepancy(orderNo: String, group: List<PgSettlementRow>): DetectedDiscrepancy =
        if (group.size > 1) {
            DetectedDiscrepancy(
                orderNo = orderNo,
                type = DiscrepancyType.DUPLICATE_IN_PG,
                ledgerAmount = null,
                pgAmount = group.sumOf { it.amount },
                detail = "원장에 없고 PG 파일에 ${group.size}건",
            )
        } else {
            DetectedDiscrepancy(
                orderNo = orderNo,
                type = DiscrepancyType.MISSING_IN_LEDGER,
                ledgerAmount = null,
                pgAmount = group.single().amount,
                detail = "PG에만 존재",
            )
        }
}

data class MatchResult(
    val matchedCount: Int,
    val discrepancies: List<DetectedDiscrepancy>,
)

data class DetectedDiscrepancy(
    val orderNo: String,
    val type: DiscrepancyType,
    val ledgerAmount: Long?,
    val pgAmount: Long?,
    val detail: String? = null,
)
