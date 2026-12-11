package com.payrecon.settlement.application.port

import com.payrecon.settlement.domain.ReconDiscrepancy
import com.payrecon.settlement.domain.ReconReport
import java.time.LocalDate

interface ReconReportRepository {
    fun findByReconDate(reconDate: LocalDate): ReconReport?
    fun save(report: ReconReport): ReconReport

    /** 재실행 시 이전 상세 행을 지우고 새로 쓴다. */
    fun replaceDiscrepancies(reportId: Long, items: List<ReconDiscrepancy>): List<ReconDiscrepancy>
    fun findDiscrepancies(reportId: Long): List<ReconDiscrepancy>
}
