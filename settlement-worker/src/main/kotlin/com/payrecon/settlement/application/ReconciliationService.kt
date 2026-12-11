package com.payrecon.settlement.application

import com.payrecon.settlement.application.port.LedgerRepository
import com.payrecon.settlement.application.port.PgSettlementReader
import com.payrecon.settlement.application.port.ReconReportRepository
import com.payrecon.settlement.domain.CorrectionPolicy
import com.payrecon.settlement.domain.DetectedDiscrepancy
import com.payrecon.settlement.domain.LedgerEntry
import com.payrecon.settlement.domain.LedgerEntryType
import com.payrecon.settlement.domain.LedgerSnapshot
import com.payrecon.settlement.domain.ReconDiscrepancy
import com.payrecon.settlement.domain.ReconReport
import com.payrecon.settlement.domain.ReconStatus
import com.payrecon.settlement.domain.ReconciliationMatcher
import com.payrecon.settlement.domain.Resolution
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.nio.charset.StandardCharsets
import java.time.Clock
import java.time.Instant
import java.time.LocalDate
import java.util.UUID

/**
 * 일별 대사. 원장과 PG 정산 파일을 주문번호로 맞춰보고 리포트를 남긴다.
 *
 * 재실행 정책: 이미 COMPLETED인 날짜는 force=true일 때만 다시 계산한다.
 * 다시 계산하면 그 리포트의 상세 행을 지우고 새로 쓰며, 자동 보정 엔트리는 결정적 UUID를 써서
 * 같은 보정이 두 번 기록되지 않는다.
 */
@Service
class ReconciliationService(
    private val reports: ReconReportRepository,
    private val ledger: LedgerRepository,
    private val pgReader: PgSettlementReader,
    private val clock: Clock,
    private val meterRegistry: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Transactional
    fun run(reconDate: LocalDate, force: Boolean = false): ReconReport {
        val existing = reports.findByReconDate(reconDate)
        if (existing != null && existing.status == ReconStatus.COMPLETED && !force) {
            return existing
        }

        val pgFile = pgReader.read(reconDate)
        val now: Instant = clock.instant()
        val report = existing ?: ReconReport(
            reconDate = reconDate,
            pgFileName = pgFile.fileName,
            startedAt = now,
        )
        report.start(now, pgFile.fileName)
        reports.save(report)
        val reportId = report.id ?: error("리포트 저장 후 id가 없다.")

        val snapshots = foldLedger(ledger.findBySettlementDate(reconDate))
        val result = ReconciliationMatcher.match(snapshots, pgFile.rows)

        val decisions = result.discrepancies.map { discrepancy -> discrepancy to CorrectionPolicy.decide(discrepancy) }
        val autoCorrected = decisions.filter { (_, resolution) -> resolution == Resolution.AUTO_CORRECTED }
        autoCorrected.forEach { (discrepancy, _) -> adjustLedger(reportId, discrepancy, reconDate, now) }
        val manualReview = decisions.size - autoCorrected.size

        reports.replaceDiscrepancies(
            reportId,
            decisions.map { (discrepancy, resolution) -> toEntity(reportId, discrepancy, resolution, now) },
        )

        report.complete(
            matchedCount = result.matchedCount,
            autoCorrectedCount = autoCorrected.size,
            manualReviewCount = manualReview,
            finishedAt = clock.instant(),
        )
        val saved = reports.save(report)

        meterRegistry.counter("payrecon.recon.manual_review").increment(manualReview.toDouble())
        log.info(
            "대사 완료 date={} matched={} autoCorrected={} manualReview={}",
            reconDate,
            result.matchedCount,
            autoCorrected.size,
            manualReview,
        )
        return saved
    }

    /** 원장의 매출(SALE) 엔트리만 주문번호로 접는다. 수수료는 PG 비교 대상이 아니다. */
    private fun foldLedger(entries: List<LedgerEntry>): List<LedgerSnapshot> =
        entries.filter { it.entryType == LedgerEntryType.SALE }
            .groupBy { it.orderNo }
            .map { (orderNo, group) ->
                LedgerSnapshot(
                    orderNo = orderNo,
                    amount = group.sumOf { it.amount },
                    currency = group.first().currency,
                )
            }

    /**
     * PG에만 있는 소액 건을 원장에 ADJUSTMENT로 남긴다.
     * source_event_id는 (주문번호, 대사일)에서 만든 결정적 UUID라 재실행해도 같은 값이 나온다.
     */
    private fun adjustLedger(
        reportId: Long,
        discrepancy: DetectedDiscrepancy,
        reconDate: LocalDate,
        now: Instant,
    ) {
        val amount = discrepancy.pgAmount ?: return
        val sourceEventId = deterministicId("RECON-ADJUSTMENT:${discrepancy.orderNo}:$reconDate")
        if (ledger.existsBySourceEvent(sourceEventId, LedgerEntryType.ADJUSTMENT)) {
            return
        }
        ledger.saveAll(
            listOf(
                LedgerEntry(
                    orderNo = discrepancy.orderNo,
                    sellerId = SELLER_ID_UNKNOWN,
                    entryType = LedgerEntryType.ADJUSTMENT,
                    amount = amount,
                    currency = CURRENCY_KRW,
                    settlementDate = reconDate,
                    sourceEventId = sourceEventId,
                    occurredAt = now,
                    createdAt = now,
                ),
            ),
        )
        log.info("자동 보정 기록 reportId={} orderNo={} amount={}", reportId, discrepancy.orderNo, amount)
    }

    private fun toEntity(
        reportId: Long,
        discrepancy: DetectedDiscrepancy,
        resolution: Resolution,
        now: Instant,
    ): ReconDiscrepancy = ReconDiscrepancy(
        reportId = reportId,
        orderNo = discrepancy.orderNo,
        discrepancyType = discrepancy.type,
        ledgerAmount = discrepancy.ledgerAmount,
        pgAmount = discrepancy.pgAmount,
        resolution = resolution,
        detail = discrepancy.detail,
        createdAt = now,
    )

    private fun deterministicId(seed: String): UUID =
        UUID.nameUUIDFromBytes(seed.toByteArray(StandardCharsets.UTF_8))

    companion object {
        /** 보정 엔트리는 원 주문의 셀러를 PG 파일에서 알 수 없어 0(미상)으로 둔다. 운영에서는 PG 응답의 셀러 매핑을 쓴다. */
        private const val SELLER_ID_UNKNOWN = 0L
        private const val CURRENCY_KRW = "KRW"
    }
}
