package com.payrecon.order.application

import com.payrecon.order.application.config.OutboxProperties
import com.payrecon.order.application.port.EventPublisher
import com.payrecon.order.application.port.OutboxRepository
import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.time.Clock

/**
 * 아웃박스 폴러. 미발행 이벤트를 오래된 순으로 Kafka에 내보내고 상태를 남긴다.
 *
 * 일부러 메서드 전체를 하나의 트랜잭션으로 감싸지 않는다.
 * 발행(외부 I/O)을 트랜잭션 안에 두면 커밋 전에 메시지가 나가고, DB가 롤백되면 유령 이벤트가 생긴다.
 * 여기서는 "발행 성공 → 상태 갱신" 순서를 이벤트 단위로 반복하고, 그 사이의 창은 소비자 멱등성으로 흡수한다.
 * 그 대가로 같은 이벤트가 두 번 발행될 수 있다(at-least-once). 의도된 트레이드오프다.
 */
@Component
class OutboxPublisher(
    private val outbox: OutboxRepository,
    private val eventPublisher: EventPublisher,
    private val properties: OutboxProperties,
    private val clock: Clock,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Scheduled(fixedDelayString = "\${payrecon.outbox.poll-interval-ms:1000}")
    fun publishPending() {
        val pending = outbox.findPending(properties.batchSize)
        if (pending.isEmpty()) {
            return
        }
        for (event in pending) {
            try {
                eventPublisher.publish(properties.topic, event.aggregateId, event.payload)
                event.markPublished(clock.instant())
                outbox.save(event)
            } catch (ex: Exception) {
                // 브로커 일시 장애는 다음 폴링에서 재시도한다. 여기서 예외를 밖으로 던지면 스케줄러가 멈춘다.
                event.markFailed(ex.message ?: ex::class.java.simpleName, properties.maxAttempts)
                outbox.save(event)
                log.warn(
                    "아웃박스 발행 실패 eventId={} attempt={} status={}",
                    event.eventId,
                    event.attemptCount,
                    event.status,
                    ex,
                )
            }
        }
    }
}
