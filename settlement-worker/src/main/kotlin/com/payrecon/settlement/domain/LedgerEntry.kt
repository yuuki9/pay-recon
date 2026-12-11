package com.payrecon.settlement.domain

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Index
import jakarta.persistence.Table
import jakarta.persistence.UniqueConstraint
import java.time.Instant
import java.time.LocalDate
import java.util.UUID

/**
 * 내부 원장. 한 번 기록되면 금액을 고치지 않고 반대 부호 엔트리를 추가하는 append-only 방식이다.
 * (source_event_id, entry_type) 유니크 제약이 같은 이벤트의 중복 기록을 DB 레벨에서 막는다.
 * 이 제약은 서비스 코드의 멱등 처리가 뚫렸을 때의 마지막 방어선이다.
 */
@Entity
@Table(
    name = "ledger_entry",
    uniqueConstraints = [UniqueConstraint(name = "uk_ledger_entry_source", columnNames = ["source_event_id", "entry_type"])],
    indexes = [Index(name = "ix_ledger_entry_date", columnList = "settlement_date")],
)
class LedgerEntry(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "order_no", nullable = false, length = 40)
    var orderNo: String,

    @Column(name = "seller_id", nullable = false)
    var sellerId: Long,

    @Enumerated(EnumType.STRING)
    @Column(name = "entry_type", nullable = false, length = 20)
    var entryType: LedgerEntryType,

    /** 부호 있는 금액. 매출은 +, 수수료·보정은 -로 기록한다. */
    @Column(name = "amount", nullable = false)
    var amount: Long,

    @Column(name = "currency", nullable = false, length = 3)
    var currency: String,

    @Column(name = "settlement_date", nullable = false)
    var settlementDate: LocalDate,

    @Column(name = "source_event_id", nullable = false)
    var sourceEventId: UUID,

    @Column(name = "occurred_at", nullable = false)
    var occurredAt: Instant,

    @Column(name = "created_at", nullable = false)
    var createdAt: Instant,
)

enum class LedgerEntryType {
    SALE,
    FEE,
    REFUND,
    ADJUSTMENT,
}
