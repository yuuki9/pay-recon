package com.payrecon.settlement.domain

/**
 * 불일치를 "자동 보정"과 "수동 확인"으로 나누는 규칙.
 *
 * 자동 보정의 조건을 좁게 잡은 이유: 자동 보정은 원장에 돈을 쓰는 행위다.
 * 원인이 분명하고 금액이 작은 경우(PG에만 있는 소액 단건)만 원장에 ADJUSTMENT를 남기고,
 * 금액이 어긋난 경우는 사람이 본다. 금액 불일치를 자동으로 맞추면 어느 쪽이 맞는지 모르는 채
 * 한쪽 숫자에 다른 쪽을 끼워 맞추게 된다.
 */
object CorrectionPolicy {
    /**
     * 자동 보정 상한(원). 이 금액 이하의 MISSING_IN_LEDGER만 보정한다.
     * 실제 운영 기준은 셀러 계약과 PG 정산 주기에 따라 정해지며, 여기서는 보수적인 예시값이다.
     */
    const val MAX_AUTO_CORRECTION_AMOUNT: Long = 1_000L

    fun decide(discrepancy: DetectedDiscrepancy): Resolution = when (discrepancy.type) {
        DiscrepancyType.MISSING_IN_LEDGER -> {
            val amount = discrepancy.pgAmount
            if (amount != null && amount in 1L..MAX_AUTO_CORRECTION_AMOUNT) {
                Resolution.AUTO_CORRECTED
            } else {
                Resolution.MANUAL_REVIEW
            }
        }

        DiscrepancyType.AMOUNT_MISMATCH,
        DiscrepancyType.MISSING_IN_PG,
        DiscrepancyType.DUPLICATE_IN_PG,
        DiscrepancyType.CURRENCY_MISMATCH,
        -> Resolution.MANUAL_REVIEW
    }
}
