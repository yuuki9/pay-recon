package com.payrecon.settlement.application.port

import com.payrecon.settlement.domain.LedgerEntry
import com.payrecon.settlement.domain.LedgerEntryType
import java.time.LocalDate
import java.util.UUID

interface LedgerRepository {
    fun saveAll(entries: List<LedgerEntry>): List<LedgerEntry>
    fun findBySettlementDate(settlementDate: LocalDate): List<LedgerEntry>

    /** 재실행해도 같은 보정 엔트리를 두 번 쓰지 않기 위한 확인. */
    fun existsBySourceEvent(sourceEventId: UUID, entryType: LedgerEntryType): Boolean
}
