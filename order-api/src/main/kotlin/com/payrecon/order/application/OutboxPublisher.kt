package com.payrecon.order.application

import com.payrecon.order.application.config.OutboxProperties
import com.payrecon.order.application.port.EventPublisher
import com.payrecon.order.application.port.OutboundMessage
import com.payrecon.order.application.port.OutboxRepository
import com.payrecon.order.domain.OutboxEvent
import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.time.Clock
import java.util.concurrent.atomic.AtomicBoolean

/**
 * 아웃박스 폴러. 미발행 이벤트를 오래된 순으로 Kafka에 내보내고 상태를 남긴다.
 *
 * 일부러 메서드 전체를 하나의 트랜잭션으로 감싸지 않는다.
 * 발행(외부 I/O)을 트랜잭션 안에 두면 커밋 전에 메시지가 나가고, DB가 롤백되면 유령 이벤트가 생긴다.
 * 그래서 **발행 → 성공분만 상태 갱신** 순서를 지킨다. 이 순서를 뒤집으면(PUBLISHED 먼저) 발행 전에
 * 표시된 이벤트가 폴링에서 사라져 그대로 유실이다.
 * 그 대가로 같은 이벤트가 두 번 발행될 수 있다(at-least-once). 소비자 멱등성이 흡수한다. 의도된 트레이드오프다.
 *
 * 처리량:
 * 한 주기 = `findPending(batch-size)` 1회 + 배치 전체 발행 1회 + 성공분 일괄 UPDATE 1회다.
 * 건수만큼 DB 왕복·`.get()` 대기가 붙지 않으므로 상한은 대략
 * `batch-size ÷ (poll-interval + 배치 처리 시간)` 이 된다.
 * 기본값(500건, 200ms, 배치 처리 50ms 가정)이면 [예상] 약 2,000건/초, 배치 처리가 즉시 끝나면 최대 2,500건/초.
 * 예전 구조(100건, 1000ms, 이벤트마다 동기 대기)의 [예상] 상한은 100건/초였다.
 */
@Component
class OutboxPublisher(
    private val outbox: OutboxRepository,
    private val eventPublisher: EventPublisher,
    private val properties: OutboxProperties,
    private val clock: Clock,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    /** 같은 인스턴스에서 폴러가 겹치지 않게 한다(배치가 다음 주기보다 오래 걸리는 경우). */
    private val running = AtomicBoolean(false)

    @Scheduled(fixedDelayString = "\${payrecon.outbox.poll-interval-ms:200}")
    fun publishPending() {
        if (!running.compareAndSet(false, true)) {
            log.debug("이전 폴링이 아직 진행 중이라 이번 주기는 건너뛴다")
            return
        }
        try {
            publishBatch()
        } finally {
            running.set(false)
        }
    }

    private fun publishBatch() {
        val pending = outbox.findPending(properties.batchSize)
        if (pending.isEmpty()) {
            return
        }

        val messages = pending.mapNotNull { event ->
            event.id?.let { OutboundMessage(it, event.aggregateId, event.payload) }
        }
        val byId = pending.associateBy { it.id }
        // 한 배치의 send() 는 구현체가 한꺼번에 걸고 전체 타임아웃 하나로 기다린다.
        val results = eventPublisher.publishAll(properties.topic, messages)

        val publishedAt = clock.instant()
        val publishedIds = mutableListOf<Long>()
        val failed = mutableListOf<OutboxEvent>()
        for (result in results) {
            val event = byId[result.id] ?: continue
            if (result.succeeded) {
                event.markPublished(publishedAt)
                publishedIds += result.id
            } else {
                event.markFailed(result.error ?: "unknown", properties.maxAttempts)
                failed += event
            }
        }

        // 발행이 끝난 뒤에만 바꾼다. 성공분은 한 번의 UPDATE 로 모아서 갱신하고,
        // 실패분은 attempt_count·last_error 를 남겨 다음 폴링에서 다시 잡히게 한다.
        if (publishedIds.isNotEmpty()) {
            outbox.markPublished(publishedIds, publishedAt)
        }
        if (failed.isNotEmpty()) {
            outbox.saveAll(failed)
            log.warn(
                "아웃박스 발행 실패 {}건, 다음 폴링에서 재시도한다. 첫 오류: {}",
                failed.size,
                failed.first().lastError,
            )
        }
        log.debug("아웃박스 배치 처리: 발행 성공 {}건, 실패 {}건", publishedIds.size, failed.size)
    }
}
