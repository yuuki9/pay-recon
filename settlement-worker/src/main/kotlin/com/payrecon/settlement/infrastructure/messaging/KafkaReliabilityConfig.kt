package com.payrecon.settlement.infrastructure.messaging

import com.payrecon.settlement.application.config.DltProperties
import com.payrecon.settlement.application.config.RetryProperties
import com.payrecon.settlement.application.failure.FailureKind
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.header.internals.RecordHeaders
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.core.KafkaOperations
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.util.backoff.BackOff
import org.springframework.util.backoff.FixedBackOff
import java.nio.charset.StandardCharsets
import java.time.Clock
import java.time.Duration

/**
 * 소비 실패의 재시도·DLT 배선.
 *
 * - 재시도: [JitteredBackOff]로 짧은 지수 백오프. 경합(정산 유니크 위반·낙관적 락)은 더 짧게 여러 번 시도한다.
 * - 소진: [DeadLetterPublishingRecoverer]가 원본 레코드를 DLT로 보낸다. 헤더에 원본 토픽/파티션/오프셋,
 *   원인 예외, 실패 시각이 함께 간다.
 * - 커밋 시점: ack-mode RECORD에서 컨테이너는 복구(DLT 발행)가 성공한 레코드만 커밋한다.
 *   `setFailIfSendResultIsError(true)`라 발행이 실패하면 복구도 실패로 남고, offset은 커밋되지 않는다.
 *   즉 "DLT에 들어간 뒤에만 offset이 넘어간다"가 라이브러리 기본 동작과 이 설정의 조합으로 성립한다.
 * - 무한 루프 차단: 재처리 횟수가 `maxReplayAttempts`를 넘긴 레코드는 DLT가 아니라 quarantine 토픽으로 보낸다.
 */
@Configuration
class KafkaReliabilityConfig(
    private val retryProperties: RetryProperties,
    private val dltProperties: DltProperties,
    private val classifier: ProcessingFailureClassifier,
    private val clock: Clock,
) {
    @Bean
    fun deadLetterPublishingRecoverer(template: KafkaOperations<*, *>): DeadLetterPublishingRecoverer {
        val recoverer = DeadLetterPublishingRecoverer(template) { record, _ ->
            TopicPartition(destinationOf(record), ANY_PARTITION)
        }
        recoverer.setFailIfSendResultIsError(true)
        recoverer.setWaitForSendResultTimeout(SEND_TIMEOUT)
        recoverer.addHeadersFunction { _, thrown -> failureHeaders(thrown) }
        return recoverer
    }

    @Bean
    fun kafkaCommonErrorHandler(recoverer: DeadLetterPublishingRecoverer): DefaultErrorHandler {
        val handler = DefaultErrorHandler(recoverer, JitteredBackOff(retryProperties.transient))
        handler.setBackOffFunction { _, thrown -> backOffFor(thrown) }
        return handler
    }

    private fun backOffFor(thrown: Exception): BackOff = when (classifier.classify(thrown)) {
        // 다시 시도해도 같은 결과다. 재시도 없이 바로 DLT로 보낸다.
        FailureKind.PERMANENT -> NO_RETRY
        FailureKind.CONTENTION -> JitteredBackOff(retryProperties.contention)
        else -> JitteredBackOff(retryProperties.transient)
    }

    private fun destinationOf(record: ConsumerRecord<*, *>): String =
        if (DltHeaders.replayCount(record.headers()) >= dltProperties.maxReplayAttempts) {
            dltProperties.quarantineTopic
        } else {
            dltProperties.topic
        }

    private fun failureHeaders(thrown: Exception): Headers {
        val headers = RecordHeaders()
        headers.add(DltHeaders.FAILURE_AT, clock.instant().toString().toByteArray(StandardCharsets.UTF_8))
        headers.add(
            DltHeaders.FAILURE_CLASSIFICATION,
            classifier.classify(thrown).name.toByteArray(StandardCharsets.UTF_8),
        )
        headers.add(DltHeaders.FAILURE_REASON, reasonOf(thrown).toByteArray(StandardCharsets.UTF_8))
        return headers
    }

    /** 로그와 DLT 헤더에 남길 한 줄짜리 사유. 가장 안쪽 원인을 쓴다. */
    private fun reasonOf(thrown: Throwable): String {
        val root = generateSequence(thrown) { current -> current.cause?.takeIf { it !== current } }
            .take(MAX_CAUSE_DEPTH)
            .last()
        return "${root.javaClass.simpleName}: ${root.message.orEmpty()}".take(MAX_REASON_LENGTH)
    }

    companion object {
        private const val ANY_PARTITION = -1
        private const val MAX_CAUSE_DEPTH = 10
        private const val MAX_REASON_LENGTH = 300
        private val SEND_TIMEOUT: Duration = Duration.ofSeconds(10)

        /** 재시도 0회. 첫 시도가 실패하면 곧바로 복구(DLT 발행)로 넘어간다. */
        private val NO_RETRY: BackOff = FixedBackOff(0L, 0L)
    }
}
