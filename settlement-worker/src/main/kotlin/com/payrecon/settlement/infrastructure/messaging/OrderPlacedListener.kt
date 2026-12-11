package com.payrecon.settlement.infrastructure.messaging

import com.fasterxml.jackson.databind.ObjectMapper
import com.payrecon.settlement.application.ApplyResult
import com.payrecon.settlement.application.SettlementService
import com.payrecon.settlement.domain.event.OrderPlaced
import org.slf4j.LoggerFactory
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.KafkaHeaders
import org.springframework.messaging.handler.annotation.Header
import org.springframework.stereotype.Component

/**
 * Kafka 인바운드 어댑터. 여기서 하는 일은 역직렬화, 서비스 호출, ack/재시도 판단뿐이다.
 *
 * ack 규칙(application.yml의 ack-mode: record):
 * - 정상 처리, 중복 감지: 메서드가 정상 종료 → offset 커밋.
 * - 일시 오류(DB down 등): 예외를 던져 컨테이너의 재시도에 맡긴다. 재시도 사이에는 멱등 처리가 중복을 막는다.
 * - 역직렬화 실패(poison message): 재시도해도 같으므로 로그만 남기고 ack한다.
 *   운영에서는 DLT로 보내는 편이 낫고, 이 스켈레톤에서는 로드맵 항목이다.
 */
@Component
class OrderPlacedListener(
    private val settlementService: SettlementService,
    private val objectMapper: ObjectMapper,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @KafkaListener(
        topics = ["\${payrecon.settlement.topic:order.placed.v1}"],
        groupId = "\${spring.kafka.consumer.group-id:settlement-worker}",
    )
    fun onMessage(
        payload: String,
        @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) key: String?,
    ) {
        val event = try {
            objectMapper.readValue(payload, OrderPlaced::class.java)
        } catch (ex: Exception) {
            log.error("OrderPlaced 역직렬화 실패. ack하고 넘어간다. key={} payload={}", key, payload.take(500), ex)
            return
        }

        try {
            when (settlementService.apply(event)) {
                ApplyResult.APPLIED ->
                    log.debug("정산 반영 orderNo={} eventId={}", event.orderNo, event.eventId)

                ApplyResult.DUPLICATE ->
                    log.info("이미 처리된 이벤트. 건너뛴다. orderNo={} eventId={}", event.orderNo, event.eventId)
            }
        } catch (ex: DataIntegrityViolationException) {
            // 동시에 같은 이벤트를 두 인스턴스가 소비한 경우. 진 쪽 트랜잭션은 전부 롤백됐고, 이긴 쪽만 반영됐다.
            log.info("동시 중복 소비로 유니크 제약 위반. ack. orderNo={} eventId={}", event.orderNo, event.eventId)
        }
    }
}
