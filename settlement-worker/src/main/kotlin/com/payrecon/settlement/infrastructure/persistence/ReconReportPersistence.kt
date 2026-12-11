package com.payrecon.settlement.infrastructure.persistence

import com.payrecon.settlement.application.port.ReconReportRepository
import com.payrecon.settlement.domain.ReconDiscrepancy
import com.payrecon.settlement.domain.ReconReport
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.stereotype.Repository
import org.springframework.transaction.annotation.Transactional
import java.time.LocalDate

interface ReconReportJpaRepository : JpaRepository<ReconReport, Long> {
    fun findByReconDate(reconDate: LocalDate): ReconReport?
}

interface ReconDiscrepancyJpaRepository : JpaRepository<ReconDiscrepancy, Long> {
    fun findByReportId(reportId: Long): List<ReconDiscrepancy>
    fun deleteByReportId(reportId: Long): Long
}

@Repository
class ReconReportRepositoryAdapter(
    private val reports: ReconReportJpaRepository,
    private val discrepancies: ReconDiscrepancyJpaRepository,
) : ReconReportRepository {
    override fun findByReconDate(reconDate: LocalDate): ReconReport? = reports.findByReconDate(reconDate)

    override fun save(report: ReconReport): ReconReport = reports.save(report)

    @Transactional
    override fun replaceDiscrepancies(reportId: Long, items: List<ReconDiscrepancy>): List<ReconDiscrepancy> {
        discrepancies.deleteByReportId(reportId)
        return discrepancies.saveAll(items)
    }

    override fun findDiscrepancies(reportId: Long): List<ReconDiscrepancy> =
        discrepancies.findByReportId(reportId)
}
