package com.payrecon.settlement.support

import com.payrecon.settlement.application.port.LedgerRepository
import com.payrecon.settlement.application.port.PgSettlementReader
import com.payrecon.settlement.application.port.ProcessedEventStore
import com.payrecon.settlement.application.port.ReconReportRepository
import com.payrecon.settlement.application.port.SettlementRepository
import com.payrecon.settlement.domain.LedgerEntry
import com.payrecon.settlement.domain.LedgerEntryType
import com.payrecon.settlement.domain.PgSettlementFile
import com.payrecon.settlement.domain.PgSettlementRow
import com.payrecon.settlement.domain.ProcessedEvent
import com.payrecon.settlement.domain.ReconDiscrepancy
import com.payrecon.settlement.domain.ReconReport
import com.payrecon.settlement.domain.Settlement
import org.springframework.dao.DataIntegrityViolationException
import java.time.Clock
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID

/** 단위 테스트용 가짜 저장소. DB 없이 서비스 로직만 검증한다. */
class InMemoryProcessedEventStore : ProcessedEventStore {
    private val keys = mutableSetOf<Pair<String, UUID>>()
    val marked = mutableListOf<ProcessedEvent>()
    private var sequence = 0L

    override fun exists(consumerGroup: String, eventId: UUID): Boolean =
        keys.contains(consumerGroup to eventId)

    override fun mark(
        consumerGroup: String,
        eventId: UUID,
        orderNo: String,
        processedAt: Instant,
    ): ProcessedEvent {
        if (!keys.add(consumerGroup to eventId)) {
            // 실제 어댑터에서는 유니크 제약 위반이다. 트랜잭션을 롤백시키는 예외를 흉내 낸다.
            throw DataIntegrityViolationException("uk_processed_event_group_event 위반")
        }
        sequence += 1
        val event = ProcessedEvent(
            id = sequence,
            consumerGroup = consumerGroup,
            eventId = eventId,
            orderNo = orderNo,
            processedAt = processedAt,
            expiresAt = processedAt.plusSeconds(7 * 24 * 3600),
        )
        marked += event
        return event
    }

    override fun deleteExpired(now: Instant): Int {
        val expired = marked.filter { it.expiresAt.isBefore(now) }
        marked.removeAll(expired)
        expired.forEach { keys.remove(it.consumerGroup to it.eventId) }
        return expired.size
    }
}

class InMemoryLedgerRepository : LedgerRepository {
    val entries = mutableListOf<LedgerEntry>()

    override fun saveAll(entries: List<LedgerEntry>): List<LedgerEntry> {
        this.entries += entries
        return entries
    }

    override fun findBySettlementDate(settlementDate: LocalDate): List<LedgerEntry> =
        entries.filter { it.settlementDate == settlementDate }

    override fun existsBySourceEvent(sourceEventId: UUID, entryType: LedgerEntryType): Boolean =
        entries.any { it.sourceEventId == sourceEventId && it.entryType == entryType }
}

class InMemorySettlementRepository : SettlementRepository {
    val rows = mutableListOf<Settlement>()
    private var sequence = 0L

    override fun find(sellerId: Long, settlementDate: LocalDate, currency: String): Settlement? =
        rows.find {
            it.sellerId == sellerId && it.settlementDate == settlementDate && it.currency == currency
        }

    override fun save(settlement: Settlement): Settlement {
        if (settlement.id == null) {
            sequence += 1
            settlement.id = sequence
            rows += settlement
        }
        return settlement
    }
}

class InMemoryReconReportRepository : ReconReportRepository {
    private val reports = mutableListOf<ReconReport>()
    private val items = mutableListOf<ReconDiscrepancy>()
    private var reportSequence = 0L
    private var itemSequence = 0L

    override fun findByReconDate(reconDate: LocalDate): ReconReport? =
        reports.find { it.reconDate == reconDate }

    override fun save(report: ReconReport): ReconReport {
        if (report.id == null) {
            reportSequence += 1
            report.id = reportSequence
            reports += report
        }
        return report
    }

    override fun replaceDiscrepancies(reportId: Long, items: List<ReconDiscrepancy>): List<ReconDiscrepancy> {
        this.items.removeAll { it.reportId == reportId }
        items.forEach {
            itemSequence += 1
            it.id = itemSequence
            this.items += it
        }
        return items
    }

    override fun findDiscrepancies(reportId: Long): List<ReconDiscrepancy> =
        items.filter { it.reportId == reportId }
}

class FakePgSettlementReader(
    private val rows: List<PgSettlementRow>,
) : PgSettlementReader {
    var readCount = 0
        private set

    override fun read(reconDate: LocalDate): PgSettlementFile {
        readCount += 1
        return PgSettlementFile(
            fileName = "pg_settlement_${reconDate}.csv",
            reconDate = reconDate,
            rows = rows,
        )
    }
}

fun fixedClock(instant: String = "2026-12-11T01:00:00Z"): Clock =
    Clock.fixed(Instant.parse(instant), ZoneOffset.UTC)
