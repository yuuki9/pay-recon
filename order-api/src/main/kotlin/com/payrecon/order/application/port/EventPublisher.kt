package com.payrecon.order.application.port

/**
 * 메시지 브로커로의 발행. 단위 테스트에서는 이 포트를 가짜로 바꿔 Kafka 없이 검증한다.
 * 반환값이 없고 예외로 실패를 알린다: 호출자가 발행 실패를 반드시 알아야 아웃박스 상태를 남길 수 있다.
 */
interface EventPublisher {
    fun publish(topic: String, key: String, payload: String)

    /**
     * 여러 건을 한 번에 발행한다. 결과는 입력과 같은 순서로 돌아오고, 실패는 예외가 아니라 값으로 알린다.
     * 한 건의 실패가 같은 배치의 다른 건을 막지 않아야 하기 때문이다(성공분은 PUBLISHED, 실패분만 다음 폴링에서 재시도).
     *
     * 기본 구현은 순차 [publish] 다. 동기 구현체와 테스트 대역은 이대로도 정확히 동작하고,
     * 실제 브로커 구현체만 [publishAll] 을 덮어써 비동기로 한꺼번에 보낸다.
     */
    fun publishAll(topic: String, messages: List<OutboundMessage>): List<PublishResult> =
        messages.map { message ->
            try {
                publish(topic, message.key, message.payload)
                PublishResult(message.id, null)
            } catch (ex: Exception) {
                PublishResult(message.id, ex.message ?: ex::class.java.simpleName)
            }
        }
}

/** 발행할 한 건. [id] 는 아웃박스 이벤트 id 로, 결과를 이벤트와 다시 짝지을 때 쓴다. */
data class OutboundMessage(
    val id: Long,
    val key: String,
    val payload: String,
)

/** 발행 결과. [error] 가 null 이면 성공이다. */
data class PublishResult(
    val id: Long,
    val error: String?,
) {
    val succeeded: Boolean
        get() = error == null
}
