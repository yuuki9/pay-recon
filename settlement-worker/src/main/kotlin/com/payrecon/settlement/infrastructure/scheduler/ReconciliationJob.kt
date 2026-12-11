package com.payrecon.settlement.infrastructure.scheduler

import com.payrecon.settlement.application.ReconciliationService
import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.time.Clock
import java.time.LocalDate
import java.time.ZoneId

/**
 * 매일 자정 직후, 전날자 대사를 돌린다.
 * 이미 COMPLETED인 날짜는 서비스가 건너뛰므로 재기동·중복 트리거에 안전하다.
 * 실패하면 트랜잭션이 롤백되어 리포트가 남지 않고, 로그와 메트릭으로만 드러난다(알림 연동은 로드맵 2주차).
 */
@Component
class ReconciliationJob(
    private val reconciliationService: ReconciliationService,
    private val clock: Clock,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Scheduled(cron = "\${payrecon.recon.cron:0 10 0 * * *}", zone = "Asia/Seoul")
    fun runDailyReconciliation() {
        val targetDate = LocalDate.ofInstant(clock.instant(), KST).minusDays(1)
        try {
            reconciliationService.run(targetDate)
        } catch (ex: Exception) {
            log.error("대사 실패 reconDate={} — 수동 재실행이 필요하다.", targetDate, ex)
        }
    }

    companion object {
        private val KST: ZoneId = ZoneId.of("Asia/Seoul")
    }
}
