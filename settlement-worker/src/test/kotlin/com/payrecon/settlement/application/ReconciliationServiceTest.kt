package com.payrecon.settlement.application

import com.payrecon.settlement.domain.LedgerEntry
import com.payrecon.settlement.domain.LedgerEntryType
import com.payrecon.settlement.domain.PgSettlementRow
import com.payrecon.settlement.domain.ReconStatus
import com.payrecon.settlement.domain.Resolution
import com.payrecon.settlement.support.FakePgSettlementReader
import com.payrecon.settlement.support.InMemoryLedgerRepository
import com.payrecon.settlement.support.InMemoryReconReportRepository
import com.payrecon.settlement.support.fixedClock
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Instant
import java.time.LocalDate
import java.util.UUID

class ReconciliationServiceTest {
    private val reconDate: LocalDate = LocalDate.of(2026, 12, 10)
    private val reports = InMemoryReconReportRepository()
    private val ledger = InMemoryLedgerRepository()

    private val pgRows = listOf(
        pgRow("ORD-MATCH", 19_800L),
        pgRow("ORD-AUTO", 700L),
        // 원장 5,000 / PG 5,100 → 금액 불일치
        pgRow("ORD-MANUAL", 5_100L),
    )
    private val reader = FakePgSettlementReader(pgRows)
    private val sut = ReconciliationService(reports, ledger, reader, fixedClock(), SimpleMeterRegistry())

    @Test
    fun `일치·자동 보정·수동 확인을 나눠 리포트에 남긴다`() {
        ledger.saveAll(
            listOf(
                saleEntry("ORD-MATCH", 19_800L),
                saleEntry("ORD-MANUAL", 5_000L),
            ),
        )

        val report = sut.run(reconDate)

        assertThat(report.status).isEqualTo(ReconStatus.COMPLETED)
        assertThat(report.matchedCount).isEqualTo(1)
        assertThat(report.autoCorrectedCount).isEqualTo(1)
        assertThat(report.manualReviewCount).isEqualTo(1)
        assertThat(report.mismatchCount).isEqualTo(2)
        assertThat(report.finishedAt).isNotNull()

        val discrepancies = reports.findDiscrepancies(report.id!!)
        assertThat(discrepancies).hasSize(2)
        assertThat(discrepancies.single { it.orderNo == "ORD-AUTO" }.resolution)
            .isEqualTo(Resolution.AUTO_CORRECTED)
        assertThat(discrepancies.single { it.orderNo == "ORD-MANUAL" }.resolution)
            .isEqualTo(Resolution.MANUAL_REVIEW)
        assertThat(discrepancies.single { it.orderNo == "ORD-MANUAL" }.pgAmount).isEqualTo(5_100L)

        // 자동 보정은 원장에 ADJUSTMENT로 흔적을 남긴다.
        val adjustments = ledger.entries.filter { it.entryType == LedgerEntryType.ADJUSTMENT }
        assertThat(adjustments).hasSize(1)
        assertThat(adjustments.single().orderNo).isEqualTo("ORD-AUTO")
        assertThat(adjustments.single().amount).isEqualTo(700L)
    }

    @Test
    fun `재실행해도 자동 보정 엔트리는 한 번만 쌓인다`() {
        // 첫 테스트와 같은 원장 상태를 만든 뒤 두 번 돌린다.
        ledger.saveAll(
            listOf(
                saleEntry("ORD-MATCH", 19_800L),
                saleEntry("ORD-MANUAL", 5_000L),
            ),
        )

        sut.run(reconDate)
        sut.run(reconDate, force = true)

        assertThat(ledger.entries.count { it.entryType == LedgerEntryType.ADJUSTMENT }).isEqualTo(1)
        assertThat(reports.findDiscrepancies(reports.findByReconDate(reconDate)!!.id!!)).hasSize(2)
    }

    @Test
    fun `완료된 날짜는 force 없이 다시 계산하지 않는다`() {
        val first = sut.run(reconDate)
        val second = sut.run(reconDate)

        assertThat(second.id).isEqualTo(first.id)
        assertThat(reader.readCount).isEqualTo(1)
    }

    private fun saleEntry(orderNo: String, amount: Long) = LedgerEntry(
        orderNo = orderNo,
        sellerId = 7L,
        entryType = LedgerEntryType.SALE,
        amount = amount,
        currency = "KRW",
        settlementDate = reconDate,
        sourceEventId = UUID.randomUUID(),
        occurredAt = Instant.parse("2026-12-10T12:00:00Z"),
        createdAt = Instant.parse("2026-12-10T12:00:01Z"),
    )

    private fun pgRow(orderNo: String, amount: Long) = PgSettlementRow(
        orderNo = orderNo,
        amount = amount,
        fee = 0L,
        currency = "KRW",
        paidAt = Instant.parse("2026-12-10T12:00:00Z"),
    )
}
