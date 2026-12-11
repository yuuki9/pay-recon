package com.payrecon.settlement.infrastructure.scheduler

import com.payrecon.settlement.application.port.ProcessedEventStore
import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import java.time.Clock

/**
 * 멱등키 TTL 정리. 보관 기간이 지난 (consumer_group, event_id) 행을 지운다.
 * 이 작업이 멈춰도 정합성은 깨지지 않고 테이블만 커진다.
 */
@Component
class ProcessedEventRetentionJob(
    private val processedEvents: ProcessedEventStore,
    private val clock: Clock,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Scheduled(cron = "\${payrecon.retention.cron:0 30 4 * * *}", zone = "Asia/Seoul")
    @Transactional
    fun deleteExpired() {
        val removed = processedEvents.deleteExpired(clock.instant())
        if (removed > 0) {
            log.info("만료된 멱등키 {}건 삭제", removed)
        }
    }
}
