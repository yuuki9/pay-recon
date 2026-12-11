package com.payrecon.settlement.application

import com.payrecon.settlement.application.port.LedgerRepository
import com.payrecon.settlement.application.port.ProcessedEventStore
import com.payrecon.settlement.application.port.SettlementRepository
import com.payrecon.settlement.domain.FeePolicy
import com.payrecon.settlement.domain.LedgerEntry
import com.payrecon.settlement.domain.LedgerEntryType
import com.payrecon.settlement.domain.Settlement
import com.payrecon.settlement.domain.event.OrderPlaced
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Clock
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneId

/**
 * OrderPlaced 하나를 정산에 반영한다.
 *
 * 멱등 처리·집계·원장 기록이 모두 한 트랜잭션이다. 어느 하나가 실패하면 전부 롤백되고,
 * 리스너는 예외를 받아 재시도(또는 중복 ack)로 넘어간다. "반쯤 반영된 정산"이 남지 않는다.
 */
@Service
class SettlementService(
    private val processedEvents: ProcessedEventStore,
    private val ledger: LedgerRepository,
    private val settlements: SettlementRepository,
    private val feePolicy: FeePolicy,
    private val clock: Clock,
) {
    @Transactional
    fun apply(event: OrderPlaced): ApplyResult {
        if (processedEvents.exists(CONSUMER_GROUP, event.eventId)) {
            return ApplyResult.DUPLICATE
        }

        val now: Instant = clock.instant()
        processedEvents.mark(CONSUMER_GROUP, event.eventId, event.orderNo, now)

        val settlementDate = settlementDateOf(event.placedAt)
        val fee = feePolicy.feeFor(event.totalAmount)
        val settlement = settlements.find(event.sellerId, settlementDate, event.currency)
            ?: Settlement(
                sellerId = event.sellerId,
                settlementDate = settlementDate,
                currency = event.currency,
            )
        settlement.addSale(event.totalAmount, fee)
        settlements.save(settlement)

        ledger.saveAll(
            listOf(
                LedgerEntry(
                    orderNo = event.orderNo,
                    sellerId = event.sellerId,
                    entryType = LedgerEntryType.SALE,
                    amount = event.totalAmount,
                    currency = event.currency,
                    settlementDate = settlementDate,
                    sourceEventId = event.eventId,
                    occurredAt = event.placedAt,
                    createdAt = now,
                ),
                LedgerEntry(
                    orderNo = event.orderNo,
                    sellerId = event.sellerId,
                    entryType = LedgerEntryType.FEE,
                    amount = -fee,
                    currency = event.currency,
                    settlementDate = settlementDate,
                    sourceEventId = event.eventId,
                    occurredAt = event.placedAt,
                    createdAt = now,
                ),
            ),
        )

        return ApplyResult.APPLIED
    }

    companion object {
        const val CONSUMER_GROUP = "settlement-worker"
        private val KST: ZoneId = ZoneId.of("Asia/Seoul")

        /** 정산일은 주문 시각의 한국 날짜다. PG 지급 주기(T+N)는 지급 단계에서 따로 계산한다. */
        fun settlementDateOf(placedAt: Instant): LocalDate = LocalDate.ofInstant(placedAt, KST)
    }
}

enum class ApplyResult {
    APPLIED,
    DUPLICATE,
}
