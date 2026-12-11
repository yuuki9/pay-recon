package com.payrecon.settlement.application

import com.payrecon.settlement.domain.FeePolicy
import com.payrecon.settlement.domain.LedgerEntryType
import com.payrecon.settlement.domain.event.OrderPlaced
import com.payrecon.settlement.support.InMemoryLedgerRepository
import com.payrecon.settlement.support.InMemoryProcessedEventStore
import com.payrecon.settlement.support.InMemorySettlementRepository
import com.payrecon.settlement.support.fixedClock
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

class SettlementServiceTest {
    private val processed = InMemoryProcessedEventStore()
    private val ledger = InMemoryLedgerRepository()
    private val settlements = InMemorySettlementRepository()
    private val feePolicy = FeePolicy(BigDecimal("0.033"))
    private val sut = SettlementService(processed, ledger, settlements, feePolicy, fixedClock())

    @Test
    fun `같은 이벤트를 두 번 소비해도 정산은 한 번만 반영된다`() {
        val event = orderPlaced(eventId = UUID.fromString("00000000-0000-0000-0000-0000000000aa"))

        val first = sut.apply(event)
        val second = sut.apply(event)

        assertThat(first).isEqualTo(ApplyResult.APPLIED)
        assertThat(second).isEqualTo(ApplyResult.DUPLICATE)

        val settlement = settlements.rows.single()
        assertThat(settlement.orderCount).isEqualTo(1)
        assertThat(settlement.grossAmount).isEqualTo(19_800L)
        // 19,800 * 0.033 = 653.4 → HALF_UP 653
        assertThat(settlement.feeAmount).isEqualTo(653L)
        assertThat(settlement.netAmount).isEqualTo(19_147L)

        // SALE + FEE 두 줄만. 중복 소비가 원장을 네 줄로 만들지 않았다.
        assertThat(ledger.entries).hasSize(2)
        assertThat(ledger.entries.map { it.entryType })
            .containsExactlyInAnyOrder(LedgerEntryType.SALE, LedgerEntryType.FEE)
        assertThat(processed.marked).hasSize(1)
    }

    @Test
    fun `서로 다른 주문은 같은 셀러의 일별 정산에 누적된다`() {
        sut.apply(orderPlaced(eventId = UUID.randomUUID(), orderNo = "ORD-20261210-AAAA0001"))
        sut.apply(orderPlaced(eventId = UUID.randomUUID(), orderNo = "ORD-20261210-AAAA0002"))

        val settlement = settlements.rows.single()
        assertThat(settlement.orderCount).isEqualTo(2)
        assertThat(settlement.grossAmount).isEqualTo(39_600L)
        assertThat(settlement.feeAmount).isEqualTo(1_306L)
        assertThat(ledger.entries).hasSize(4)
    }

    @Test
    fun `셀러가 다르면 정산 행이 따로 생긴다`() {
        sut.apply(orderPlaced(eventId = UUID.randomUUID(), sellerId = 7L))
        sut.apply(orderPlaced(eventId = UUID.randomUUID(), sellerId = 8L))

        assertThat(settlements.rows).hasSize(2)
        assertThat(settlements.rows.map { it.sellerId }).containsExactlyInAnyOrder(7L, 8L)
    }

    @Test
    fun `정산일은 주문 시각의 한국 날짜다`() {
        // 2026-12-10T15:30Z = 2026-12-11 00:30 KST
        val event = orderPlaced(eventId = UUID.randomUUID(), placedAt = Instant.parse("2026-12-10T15:30:00Z"))

        sut.apply(event)

        assertThat(settlements.rows.single().settlementDate.toString()).isEqualTo("2026-12-11")
    }

    private fun orderPlaced(
        eventId: UUID,
        orderNo: String = "ORD-20261210-BBBB0001",
        sellerId: Long = 7L,
        placedAt: Instant = Instant.parse("2026-12-10T12:00:00Z"),
    ) = OrderPlaced(
        eventId = eventId,
        orderNo = orderNo,
        sellerId = sellerId,
        customerId = 42L,
        currency = "KRW",
        totalAmount = 19_800L,
        itemCount = 3,
        placedAt = placedAt,
    )
}
