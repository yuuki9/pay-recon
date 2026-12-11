package com.payrecon.settlement.support

import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.KafkaException
import org.springframework.kafka.core.KafkaOperations
import org.springframework.kafka.core.ProducerFactory
import org.springframework.kafka.support.SendResult
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger

/**
 * DLT 발행만 골라 실패시키는 장치.
 *
 * "DLT 발행이 성공한 뒤에만 원본 offset이 커밋된다"를 확인하려면, 발행이 실패한 시점의 상태를 볼 수 있어야 한다.
 * 게이트가 닫혀 있는 동안 DLT 발행을 실패시키면 Spring Kafka는 그 레코드를 복구 실패로 보고 offset을 커밋하지 않는다.
 * 시도 횟수를 세어 두므로, 테스트는 "발행을 시도했는데도 커밋되지 않았다"를 근거로 쓸 수 있다.
 *
 * 원본 토픽 발행(재처리)은 게이트를 지나지 않는다.
 */
class DltPublishGate {
    private val attempts = AtomicInteger()

    @Volatile
    private var failing = false

    /** [open]할 때까지 DLT 발행을 실패시킨다. */
    fun failUntilOpened() {
        failing = true
    }

    fun open() {
        failing = false
    }

    fun attemptCount(): Int = attempts.get()

    fun awaitAttempt(timeoutMillis: Long): Boolean {
        val deadline = System.currentTimeMillis() + timeoutMillis
        while (System.currentTimeMillis() < deadline) {
            if (attempts.get() > 0) {
                return true
            }
            Thread.sleep(POLL_MILLIS)
        }
        return attempts.get() > 0
    }

    fun beforePublish() {
        attempts.incrementAndGet()
        if (failing) {
            throw KafkaException("테스트 주입: DLT 발행 실패")
        }
    }

    companion object {
        private const val POLL_MILLIS = 20L
    }
}

/** KafkaTemplate을 감싸 DLT 발행만 게이트에 세운다. 나머지 메서드는 Kotlin 클래스 위임으로 그대로 넘긴다. */
class GatedKafkaOperations(
    private val delegate: KafkaOperations<Any, Any>,
    private val gate: DltPublishGate,
) : KafkaOperations<Any, Any> by delegate {
    /**
     * Kotlin 클래스 위임은 Java 인터페이스의 default 메서드를 넘기지 않는다(인터페이스 기본 구현이 실행된다).
     * DeadLetterPublishingRecoverer가 발행 타임아웃을 계산할 때 쓰므로 직접 넘긴다.
     */
    override fun getProducerFactory(): ProducerFactory<Any, Any> = delegate.producerFactory
    override fun send(record: ProducerRecord<Any, Any>): CompletableFuture<SendResult<Any, Any>> {
        gate.beforePublish()
        return delegate.send(record)
    }
}
