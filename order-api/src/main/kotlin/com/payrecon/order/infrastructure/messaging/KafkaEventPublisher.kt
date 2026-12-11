package com.payrecon.order.infrastructure.messaging

import com.payrecon.order.application.port.EventPublisher
import com.payrecon.order.application.port.OutboundMessage
import com.payrecon.order.application.port.PublishResult
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import org.springframework.stereotype.Component
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

/**
 * Kafka 발행.
 *
 * 단건 [publish] 는 동기로 기다린다: fire-and-forget 으로 보내면 브로커 오류가 콜백에서만 보여
 * 아웃박스 상태에 남기 어렵다.
 *
 * 배치 [publishAll] 은 다르게 한다. 배치 전체의 send() 를 **먼저 연속으로 걸어** 병렬로 브로커에 보내고,
 * 돌아온 CompletableFuture 를 한 바퀴 돌며 **전체 타임아웃 하나**로 기다린다. 이벤트마다 `.get()` 으로
 * 기다리면 배치 시간이 건수에 비례해 늘어(100건 × 5초 = 최악 500초) 발행 상한이 다시 건수에 묶인다.
 * 타임아웃 안에 끝나지 않은 건은 실패로 돌려 다음 폴링에서 재시도한다(발행 전 상태 변경은 하지 않는다).
 *
 * 파티션 키는 이벤트마다 그대로 넘긴다(aggregateId = 주문번호). Kafka 는 같은 키를 같은 파티션에 넣고,
 * 프로듀서가 `enable.idempotence=true` + `max.in.flight.requests.per.connection=5` 라서
 * 파티션 안 순서는 유지된다.
 */
@Component
class KafkaEventPublisher(
    private val kafkaTemplate: KafkaTemplate<String, String>,
) : EventPublisher {
    override fun publish(topic: String, key: String, payload: String) {
        kafkaTemplate.send(topic, key, payload).get(SEND_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
    }

    override fun publishAll(topic: String, messages: List<OutboundMessage>): List<PublishResult> {
        if (messages.isEmpty()) {
            return emptyList()
        }
        val inFlight = messages.map { message ->
            message.id to kafkaTemplate.send(topic, message.key, message.payload)
        }
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(BATCH_TIMEOUT_MILLIS)
        return inFlight.map { (id, future) -> await(id, future, deadline) }
    }

    private fun await(
        id: Long,
        future: CompletableFuture<SendResult<String, String>>,
        deadline: Long,
    ): PublishResult =
        try {
            val remainingNanos = maxOf(deadline - System.nanoTime(), 0L)
            future.get(remainingNanos, TimeUnit.NANOSECONDS)
            PublishResult(id, null)
        } catch (ex: InterruptedException) {
            // 인터럽트 플래그를 되살려 두고 실패로 남긴다. 다음 폴링에서 다시 시도된다.
            Thread.currentThread().interrupt()
            PublishResult(id, "interrupted while waiting for send")
        } catch (ex: Exception) {
            val cause = generateSequence<Throwable>(ex) { it.cause }.last()
            PublishResult(id, cause.message ?: cause::class.java.simpleName)
        }

    companion object {
        /** 단건 발행(동기) 타임아웃. */
        private const val SEND_TIMEOUT_MILLIS = 5_000L

        /** 배치 전체 타임아웃. 배치가 커도 이 시간 안에 확인된 건만 성공으로 본다. */
        private const val BATCH_TIMEOUT_MILLIS = 5_000L
    }
}
