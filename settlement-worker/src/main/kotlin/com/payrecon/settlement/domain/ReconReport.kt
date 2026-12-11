package com.payrecon.settlement.domain

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import jakarta.persistence.UniqueConstraint
import java.time.Instant
import java.time.LocalDate

/**
 * 하루치 대사 실행 결과의 헤더. 상세 행은 recon_discrepancy에 남는다.
 * recon_date 유니크: 같은 날짜는 리포트 하나만 존재하고, 재실행은 그 리포트를 갱신한다.
 */
@Entity
@Table(
    name = "recon_report",
    uniqueConstraints = [UniqueConstraint(name = "uk_recon_report_date", columnNames = ["recon_date"])],
)
class ReconReport(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "recon_date", nullable = false)
    var reconDate: LocalDate,

    @Column(name = "pg_file_name", nullable = false, length = 200)
    var pgFileName: String,

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    var status: ReconStatus = ReconStatus.RUNNING,

    @Column(name = "matched_count", nullable = false)
    var matchedCount: Int = 0,

    @Column(name = "mismatch_count", nullable = false)
    var mismatchCount: Int = 0,

    @Column(name = "auto_corrected_count", nullable = false)
    var autoCorrectedCount: Int = 0,

    @Column(name = "manual_review_count", nullable = false)
    var manualReviewCount: Int = 0,

    @Column(name = "started_at", nullable = false)
    var startedAt: Instant,

    @Column(name = "finished_at")
    var finishedAt: Instant? = null,
) {
    fun start(startedAt: Instant, pgFileName: String) {
        this.status = ReconStatus.RUNNING
        this.startedAt = startedAt
        this.pgFileName = pgFileName
        this.matchedCount = 0
        this.mismatchCount = 0
        this.autoCorrectedCount = 0
        this.manualReviewCount = 0
        this.finishedAt = null
    }

    fun complete(matchedCount: Int, autoCorrectedCount: Int, manualReviewCount: Int, finishedAt: Instant) {
        this.matchedCount = matchedCount
        this.autoCorrectedCount = autoCorrectedCount
        this.manualReviewCount = manualReviewCount
        this.mismatchCount = autoCorrectedCount + manualReviewCount
        this.finishedAt = finishedAt
        this.status = ReconStatus.COMPLETED
    }

    fun fail(finishedAt: Instant) {
        this.finishedAt = finishedAt
        this.status = ReconStatus.FAILED
    }
}

enum class ReconStatus {
    RUNNING,
    COMPLETED,
    FAILED,
}
