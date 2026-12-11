package com.payrecon.settlement.application.port

import com.payrecon.settlement.domain.Settlement
import java.time.LocalDate

interface SettlementRepository {
    fun find(sellerId: Long, settlementDate: LocalDate, currency: String): Settlement?
    fun save(settlement: Settlement): Settlement
}
