package com.payrecon.settlement.support

import org.apache.kafka.clients.producer.ProducerRecord
import org.springframework.kafka.core.KafkaOperations
import org.springframework.kafka.support.SendResult
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/**
 * DLT 발행을 잠깐 붙잡아 두는 장치.
 *
 * "DLT 발행이 성공한 뒤에만 원본 offset이 커밋된다"를 관찰하려면, 발행이 끝나기 전의 상태를 볼 수 있어야 한다.
 * 그래서 DLT 발행용 `KafkaOperations`만 이 게이트에 세우고, 원본 토픽 발행(재처리)은 그대로 통과시킨다.
 */
class DltPublishGate {
    private val entered = CountDownLatch(1)
    private val released = CountDownLatch(1)

    @Volatile
    private var blocking = false

    fun block() {
        blocking = true
    }

    fun release() {
        blocking = false
        released.countDown()
    }

    /** 발행이 게이트 앞에 도착할 때까지 기다린다. 도착하면 true. */
    fun awaitEntered(): Boolean = entered.await(GATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)

    fun awaitPublishAllowed() {
        if (!blocking) {
            return
        }
        entered.countDown()
        released.await(GATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
    }

    companion object {
        private const val GATE_TIMEOUT_SECONDS = 30L
    }
}

/** KafkaTemplate을 감싸 DLT 발행만 게이트에 세운다. 나머지 메서드는 Kotlin 클래스 위임으로 그대로 넘긴다. */
class GatedKafkaOperations(
    private val delegate: KafkaOperations<Any, Any>,
    private val gate: DltPublishGate,
) : KafkaOperations<Any, Any> by delegate {
    override fun send(record: ProducerRecord<Any, Any>): CompletableFuture<SendResult<Any, Any>> {
        gate.awaitPublishAllowed()
        return delegate.send(record)
    }
}
