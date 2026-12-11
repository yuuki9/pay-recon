package com.payrecon.order.infrastructure.messaging

import com.payrecon.order.application.port.EventPublisher
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import java.util.concurrent.TimeUnit

/**
 * Kafka 발행은 동기적으로 기다린다.
 * fire-and-forget으로 보내면 브로커 오류가 콜백에서만 보여 아웃박스 상태에 남기 어렵다.
 * 대신 폴링 한 배치가 브로커 지연에 묶이므로 타임아웃을 짧게 둔다(기본 5초).
 */
@Component
class KafkaEventPublisher(
    private val kafkaTemplate: KafkaTemplate<String, String>,
) : EventPublisher {
    override fun publish(topic: String, key: String, payload: String) {
        kafkaTemplate.send(topic, key, payload).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS)
    }

    companion object {
        private const val SEND_TIMEOUT_SECONDS = 5L
    }
}
