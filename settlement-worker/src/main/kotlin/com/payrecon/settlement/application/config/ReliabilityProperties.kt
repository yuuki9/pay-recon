package com.payrecon.settlement.application.config

import com.payrecon.settlement.domain.event.OrderPlaced
import org.springframework.boot.context.properties.ConfigurationProperties

/**
 * 재시도 백오프 한 벌. "한 번 실패한 레코드를 붙잡고 몇 번, 얼마나 쉬며 다시 시도할지"를 나타낸다.
 * 지터는 동시에 몰린 재시도가 같은 시각에 다시 겹치지 않게 대기 시간을 흔드는 비율이다.
 */
data class BackoffSettings(
    /** 첫 재시도 전 대기(ms). */
    val initialMs: Long = 200,
    /** 실패할 때마다 곱해지는 배수. */
    val multiplier: Double = 2.0,
    /** 한 번의 대기 상한(ms). 지터는 이 값에 더해지므로 실제 대기는 최대 `maxMs * (1 + jitter)`다. */
    val maxMs: Long = 800,
    /** 재시도 횟수 상한. 이 횟수를 다 쓰면 DLT로 넘긴다. */
    val maxRetries: Int = 3,
    /** 대기 시간에 더하는 무작위 비율. 0.2면 최대 20%를 더 기다린다. */
    val jitter: Double = 0.2,
)

@ConfigurationProperties(prefix = "payrecon.retry")
data class RetryProperties(
    /** DB·브로커 같은 일시 장애. 한 번 실패는 곧 풀리는 경우가 많아 조금 길게 쉰다. */
    val transient: BackoffSettings = BackoffSettings(),
    /**
     * 정산 유니크 위반·낙관적 락처럼 같은 셀러·일자 행에 몰린 동시 경합.
     * 다음 시도가 곧 성공하는 경우가 대부분이라 짧게 여러 번 시도하는 편이 처리량에 낫다.
     */
    val contention: BackoffSettings = BackoffSettings(
        initialMs = 10,
        multiplier = 2.0,
        maxMs = 200,
        maxRetries = 5,
        jitter = 0.3,
    ),
)

@ConfigurationProperties(prefix = "payrecon.dlt")
data class DltProperties(
    /** 재시도를 소진한 원본 레코드가 모이는 토픽. */
    val topic: String = "${OrderPlaced.TOPIC}.DLT",
    /** 재처리해도 또 실패한 레코드의 종착지. 자동으로 다시 꺼내지 않는다(사람이 확인한다). */
    val quarantineTopic: String = "${OrderPlaced.TOPIC}.QUARANTINE",
    /** 한 레코드를 DLT에서 몇 번까지 원본 토픽으로 다시 보낼지. 이 횟수를 넘겨 실패하면 quarantine으로 간다. */
    val maxReplayAttempts: Int = 2,
    /** 재처리 전용 컨슈머 그룹. 같은 DLT 레코드를 두 번 재발행하지 않도록 진행 지점을 여기에 남긴다. */
    val replayGroup: String = "settlement-worker-dlt-replay",
    /** 재처리 요청 한 번에 내보낼 수 있는 최대 건수. */
    val replayLimit: Int = 100,
)
