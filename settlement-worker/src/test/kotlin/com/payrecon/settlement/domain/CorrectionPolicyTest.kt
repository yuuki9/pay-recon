package com.payrecon.settlement.domain

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

class CorrectionPolicyTest {
    @Test
    fun `금액 불일치는 자동 보정하지 않고 수동 확인으로 보낸다`() {
        val discrepancy = DetectedDiscrepancy(
            orderNo = "ORD-0001",
            type = DiscrepancyType.AMOUNT_MISMATCH,
            ledgerAmount = 19_800L,
            pgAmount = 18_900L,
        )

        assertThat(CorrectionPolicy.decide(discrepancy)).isEqualTo(Resolution.MANUAL_REVIEW)
    }

    @Test
    fun `PG에만 있는 소액 단건은 자동 보정 대상이다`() {
        val discrepancy = DetectedDiscrepancy(
            orderNo = "ORD-0002",
            type = DiscrepancyType.MISSING_IN_LEDGER,
            ledgerAmount = null,
            pgAmount = 700L,
        )

        assertThat(CorrectionPolicy.decide(discrepancy)).isEqualTo(Resolution.AUTO_CORRECTED)
    }

    @Test
    fun `PG에만 있어도 상한을 넘으면 사람이 본다`() {
        val discrepancy = DetectedDiscrepancy(
            orderNo = "ORD-0003",
            type = DiscrepancyType.MISSING_IN_LEDGER,
            ledgerAmount = null,
            pgAmount = CorrectionPolicy.MAX_AUTO_CORRECTION_AMOUNT + 1,
        )

        assertThat(CorrectionPolicy.decide(discrepancy)).isEqualTo(Resolution.MANUAL_REVIEW)
    }

    @Test
    fun `원장에만 있는 주문과 중복은 자동 보정하지 않는다`() {
        val missingInPg = DetectedDiscrepancy("ORD-0004", DiscrepancyType.MISSING_IN_PG, 1_000L, null)
        val duplicate = DetectedDiscrepancy("ORD-0005", DiscrepancyType.DUPLICATE_IN_PG, 1_000L, 2_000L)

        assertThat(CorrectionPolicy.decide(missingInPg)).isEqualTo(Resolution.MANUAL_REVIEW)
        assertThat(CorrectionPolicy.decide(duplicate)).isEqualTo(Resolution.MANUAL_REVIEW)
    }
}
