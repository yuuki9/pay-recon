package com.payrecon.order.application.port

/**
 * 메시지 브로커로의 발행. 단위 테스트에서는 이 포트를 가짜로 바꿔 Kafka 없이 검증한다.
 * 반환값이 없고 예외로 실패를 알린다: 호출자가 발행 실패를 반드시 알아야 아웃박스 상태를 남길 수 있다.
 */
interface EventPublisher {
    fun publish(topic: String, key: String, payload: String)
}
