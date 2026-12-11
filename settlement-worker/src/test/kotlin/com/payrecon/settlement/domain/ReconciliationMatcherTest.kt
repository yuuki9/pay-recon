package com.payrecon.settlement.domain

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Instant

class ReconciliationMatcherTest {
    private val paidAt: Instant = Instant.parse("2026-12-10T12:00:00Z")

    @Test
    fun `금액이 어긋난 PG 행은 AMOUNT_MISMATCH로 분류된다`() {
        val ledger = listOf(LedgerSnapshot("ORD-0001", 19_800L, "KRW"))
        val pg = listOf(PgSettlementRow("ORD-0001", 18_900L, 653L, "KRW", paidAt))

        val result = ReconciliationMatcher.match(ledger, pg)

        assertThat(result.matchedCount).isZero()
        assertThat(result.discrepancies).hasSize(1)
        val discrepancy = result.discrepancies.single()
        assertThat(discrepancy.type).isEqualTo(DiscrepancyType.AMOUNT_MISMATCH)
        assertThat(discrepancy.ledgerAmount).isEqualTo(19_800L)
        assertThat(discrepancy.pgAmount).isEqualTo(18_900L)
    }

    @Test
    fun `금액이 같은 행은 matched로 세고 불일치를 만들지 않는다`() {
        val ledger = listOf(LedgerSnapshot("ORD-0001", 19_800L, "KRW"))
        val pg = listOf(PgSettlementRow("ORD-0001", 19_800L, 653L, "KRW", paidAt))

        val result = ReconciliationMatcher.match(ledger, pg)

        assertThat(result.matchedCount).isEqualTo(1)
        assertThat(result.discrepancies).isEmpty()
    }

    @Test
    fun `한쪽에만 있는 주문은 누락으로 분류된다`() {
        val ledger = listOf(
            LedgerSnapshot("ORD-LEDGER-ONLY", 10_000L, "KRW"),
            LedgerSnapshot("ORD-BOTH", 5_000L, "KRW"),
        )
        val pg = listOf(
            PgSettlementRow("ORD-BOTH", 5_000L, 165L, "KRW", paidAt),
            PgSettlementRow("ORD-PG-ONLY", 700L, 23L, "KRW", paidAt),
        )

        val result = ReconciliationMatcher.match(ledger, pg)

        assertThat(result.matchedCount).isEqualTo(1)
        assertThat(result.discrepancies.map { it.orderNo to it.type }).containsExactlyInAnyOrder(
            "ORD-LEDGER-ONLY" to DiscrepancyType.MISSING_IN_PG,
            "ORD-PG-ONLY" to DiscrepancyType.MISSING_IN_LEDGER,
        )
    }

    @Test
    fun `같은 주문번호가 PG 파일에 두 번 나오면 중복으로 분류된다`() {
        val ledger = listOf(LedgerSnapshot("ORD-DUP", 19_800L, "KRW"))
        val pg = listOf(
            PgSettlementRow("ORD-DUP", 19_800L, 653L, "KRW", paidAt),
            PgSettlementRow("ORD-DUP", 19_800L, 653L, "KRW", paidAt.plusSeconds(60)),
        )

        val result = ReconciliationMatcher.match(ledger, pg)

        assertThat(result.discrepancies).hasSize(1)
        assertThat(result.discrepancies.single().type).isEqualTo(DiscrepancyType.DUPLICATE_IN_PG)
        assertThat(result.discrepancies.single().pgAmount).isEqualTo(39_600L)
    }

    @Test
    fun `통화가 다르면 금액이 같아도 불일치다`() {
        val ledger = listOf(LedgerSnapshot("ORD-USD", 19_800L, "KRW"))
        val pg = listOf(PgSettlementRow("ORD-USD", 19_800L, 653L, "USD", paidAt))

        val result = ReconciliationMatcher.match(ledger, pg)

        assertThat(result.discrepancies.single().type).isEqualTo(DiscrepancyType.CURRENCY_MISMATCH)
    }
}
