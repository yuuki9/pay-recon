package com.payrecon.settlement.api

import com.payrecon.settlement.application.ReconciliationService
import com.payrecon.settlement.domain.ReconReport
import org.springframework.format.annotation.DateTimeFormat
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.time.LocalDate

/**
 * 대사 수동 실행. 배치가 실패했거나 과거 날짜를 다시 맞춰볼 때 쓴다.
 *
 * 주의: 이 엔드포인트에는 인증이 없다. 로컬 확인용이고, 운영에 올릴 때는
 * 관리자 인증과 감사 로그(누가 어떤 날짜를 재실행했는지)를 반드시 붙여야 한다. 로드맵 2주차 항목.
 */
@RestController
@RequestMapping("/admin/recon")
class ReconAdminController(
    private val reconciliationService: ReconciliationService,
) {
    @PostMapping("/{reconDate}")
    fun run(
        @PathVariable @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) reconDate: LocalDate,
        @RequestParam(defaultValue = "false") force: Boolean,
    ): ReconResponse = ReconResponse.from(reconciliationService.run(reconDate, force))
}

data class ReconResponse(
    val reconDate: LocalDate,
    val status: String,
    val pgFileName: String,
    val matchedCount: Int,
    val mismatchCount: Int,
    val autoCorrectedCount: Int,
    val manualReviewCount: Int,
) {
    companion object {
        fun from(report: ReconReport) = ReconResponse(
            reconDate = report.reconDate,
            status = report.status.name,
            pgFileName = report.pgFileName,
            matchedCount = report.matchedCount,
            mismatchCount = report.mismatchCount,
            autoCorrectedCount = report.autoCorrectedCount,
            manualReviewCount = report.manualReviewCount,
        )
    }
}
