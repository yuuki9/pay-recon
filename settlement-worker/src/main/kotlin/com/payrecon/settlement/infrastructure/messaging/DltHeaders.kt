package com.payrecon.settlement.infrastructure.messaging

import org.apache.kafka.common.header.Headers
import java.nio.charset.StandardCharsets

/**
 * DLT·재처리 경로가 함께 읽는 헤더 이름.
 *
 * Spring의 `DeadLetterPublishingRecoverer`가 기본으로 붙이는 헤더(`kafka_dlt-original-topic`,
 * `kafka_dlt-exception-*` 등)에 아래 헤더를 더한다. 원본 헤더도 그대로 따라온다.
 */
object DltHeaders {
    /** 이 레코드가 DLT에서 원본 토픽으로 다시 나간 횟수. */
    const val REPLAY_COUNT = "x-replay-count"

    /** 재처리로 다시 발행된 레코드임을 표시한다. */
    const val REPLAYED_FROM_DLT = "x-replayed-from-dlt"

    /** 재처리를 실행한 시각(ISO-8601). */
    const val REPLAY_AT = "x-replay-at"

    /** 재시도를 소진해 DLT로 보낸 시각(ISO-8601). */
    const val FAILURE_AT = "x-failure-at"

    /** DLT로 보낼 때의 실패 분류(CONTENTION/TRANSIENT/PERMANENT). */
    const val FAILURE_CLASSIFICATION = "x-failure-classification"

    /** 사람이 바로 읽을 수 있는 실패 사유(최상위 예외 + 메시지). */
    const val FAILURE_REASON = "x-failure-reason"

    fun replayCount(headers: Headers): Int {
        val header = headers.lastHeader(REPLAY_COUNT) ?: return 0
        return String(header.value(), StandardCharsets.UTF_8).toIntOrNull() ?: 0
    }
}
