package com.payrecon.settlement.infrastructure.persistence

import com.payrecon.settlement.application.port.LedgerRepository
import com.payrecon.settlement.application.port.ProcessedEventStore
import com.payrecon.settlement.application.port.SettlementRepository
import com.payrecon.settlement.domain.LedgerEntry
import com.payrecon.settlement.domain.LedgerEntryType
import com.payrecon.settlement.domain.ProcessedEvent
import com.payrecon.settlement.domain.Settlement
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.stereotype.Repository
import java.time.Instant
import java.time.LocalDate
import java.util.UUID

interface LedgerEntryJpaRepository : JpaRepository<LedgerEntry, Long> {
    fun findBySettlementDate(settlementDate: LocalDate): List<LedgerEntry>
    fun existsBySourceEventIdAndEntryType(sourceEventId: UUID, entryType: LedgerEntryType): Boolean
}

interface SettlementJpaRepository : JpaRepository<Settlement, Long> {
    fun findBySellerIdAndSettlementDateAndCurrency(
        sellerId: Long,
        settlementDate: LocalDate,
        currency: String,
    ): Settlement?
}

interface ProcessedEventJpaRepository : JpaRepository<ProcessedEvent, Long> {
    fun existsByConsumerGroupAndEventId(consumerGroup: String, eventId: UUID): Boolean
    fun deleteByExpiresAtBefore(cutoff: Instant): Long
}

@Repository
class LedgerRepositoryAdapter(
    private val delegate: LedgerEntryJpaRepository,
) : LedgerRepository {
    override fun saveAll(entries: List<LedgerEntry>): List<LedgerEntry> = delegate.saveAll(entries)

    override fun findBySettlementDate(settlementDate: LocalDate): List<LedgerEntry> =
        delegate.findBySettlementDate(settlementDate)

    override fun existsBySourceEvent(sourceEventId: UUID, entryType: LedgerEntryType): Boolean =
        delegate.existsBySourceEventIdAndEntryType(sourceEventId, entryType)
}

@Repository
class SettlementRepositoryAdapter(
    private val delegate: SettlementJpaRepository,
) : SettlementRepository {
    override fun find(sellerId: Long, settlementDate: LocalDate, currency: String): Settlement? =
        delegate.findBySellerIdAndSettlementDateAndCurrency(sellerId, settlementDate, currency)

    override fun save(settlement: Settlement): Settlement = delegate.save(settlement)
}

@Repository
class ProcessedEventStoreAdapter(
    private val delegate: ProcessedEventJpaRepository,
) : ProcessedEventStore {
    override fun exists(consumerGroup: String, eventId: UUID): Boolean =
        delegate.existsByConsumerGroupAndEventId(consumerGroup, eventId)

    override fun mark(
        consumerGroup: String,
        eventId: UUID,
        orderNo: String,
        processedAt: Instant,
    ): ProcessedEvent = delegate.saveAndFlush(
        ProcessedEvent(
            consumerGroup = consumerGroup,
            eventId = eventId,
            orderNo = orderNo,
            processedAt = processedAt,
            expiresAt = processedAt.plus(TTL),
        ),
    )

    override fun deleteExpired(now: Instant): Int =
        delegate.deleteByExpiresAtBefore(now).toInt()

    companion object {
        /** 멱등키 보관 기간. Kafka 재배달·재처리 창구(최대 7일)를 덮을 만큼 잡는다. */
        val TTL: java.time.Duration = java.time.Duration.ofDays(7)
    }
}
