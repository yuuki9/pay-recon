package com.payrecon.settlement.infrastructure.messaging

import com.payrecon.settlement.application.config.BackoffSettings
import org.springframework.util.backoff.BackOff
import org.springframework.util.backoff.BackOffExecution
import kotlin.random.Random

/**
 * 지수 백오프 + 지터.
 *
 * 재시도 횟수 상한은 설정값 그대로 지키고, 각 대기 시간에만 무작위를 더한다.
 * 같은 쪽에 몰린 레코드들이 같은 밀리초에 다시 몰리지 않게 하려는 것이다(D3: 1초 고정 백오프로 소비가 멈추던 문제).
 */
class JitteredBackOff(
    private val settings: BackoffSettings,
    private val random: Random = Random.Default,
) : BackOff {
    override fun start(): BackOffExecution = Execution()

    private inner class Execution : BackOffExecution {
        private var attempt = 0
        private var interval = settings.initialMs

        override fun nextBackOff(): Long {
            if (attempt >= settings.maxRetries) {
                return BackOffExecution.STOP
            }
            val base = interval
            attempt += 1
            interval = minOf(settings.maxMs, (base * settings.multiplier).toLong())
            val jitterRange = (base * settings.jitter).toLong()
            return base + if (jitterRange <= 0L) 0L else random.nextLong(jitterRange + 1)
        }
    }
}
