package com.payrecon.settlement.infrastructure.messaging

import com.payrecon.settlement.application.config.BackoffSettings
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.util.backoff.BackOffExecution
import kotlin.random.Random

class JitteredBackOffTest {
    @Test
    fun `대기 시간은 배수로 늘고 재시도 횟수 상한에서 멈춘다`() {
        val settings = BackoffSettings(initialMs = 10, multiplier = 2.0, maxMs = 40, maxRetries = 3, jitter = 0.0)
        val execution = JitteredBackOff(settings).start()

        assertThat(execution.nextBackOff()).isEqualTo(10L)
        assertThat(execution.nextBackOff()).isEqualTo(20L)
        assertThat(execution.nextBackOff()).isEqualTo(40L)
        assertThat(execution.nextBackOff()).isEqualTo(BackOffExecution.STOP)
    }

    @Test
    fun `지터는 재시도 횟수를 늘리지 않고 대기 시간에만 더해진다`() {
        val settings = BackoffSettings(initialMs = 100, multiplier = 2.0, maxMs = 200, maxRetries = 2, jitter = 0.5)
        val execution = JitteredBackOff(settings, Random(42)).start()

        assertThat(execution.nextBackOff()).isBetween(100L, 150L)
        assertThat(execution.nextBackOff()).isBetween(200L, 300L)
        assertThat(execution.nextBackOff()).isEqualTo(BackOffExecution.STOP)
    }
}
