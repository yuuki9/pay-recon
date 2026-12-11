package com.payrecon.settlement.infrastructure.messaging

import com.fasterxml.jackson.databind.ObjectMapper
import com.payrecon.settlement.application.ApplyResult
import com.payrecon.settlement.application.SettlementService
import com.payrecon.settlement.application.failure.FailureKind
import com.payrecon.settlement.application.failure.PermanentEventException
import com.payrecon.settlement.application.failure.RetryableEventException
import com.payrecon.settlement.domain.event.OrderPlaced
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.KafkaHeaders
import org.springframework.messaging.handler.annotation.Header
import org.springframework.stereotype.Component

/**
 * Kafka 인바운드 어댑터. 여기서 하는 일은 역직렬화, 서비스 호출, 실패 분류뿐이다.
 *
 * ack 규칙(application.yml의 ack-mode: record):
 * - 정상 처리: 메서드가 정상 종료 → offset 커밋.
 * - 중복(processed_event 행이 이미 있음): 정상 종료 → offset 커밋. **중복 판정의 유일한 근거는 멱등키다.**
 * - 이미 반영된 이벤트(processed_event·원장 유니크 위반): 정상 종료 → offset 커밋.
 * - 경합(정산 유니크 위반·낙관적 락)과 일시 장애: 예외를 던져 백오프 재시도로 넘긴다. 트랜잭션은 통째로 롤백됐으므로
 *   다음 시도는 처음부터 다시 실행된다. 재시도를 다 쓰면 DLT로 간다.
 * - 영구 오류(깨진 payload 등): 재시도 없이 DLT로 간다.
 *
 * 예외를 잡아 ack하는 경로는 위의 "이미 반영됨" 두 경우뿐이다. 정산 유니크 위반을 ack하던 예전 코드가
 * 이벤트 1건을 잃은 원인이었다(D2).
 */
@Component
class OrderPlacedListener(
    private val settlementService: SettlementService,
    private val objectMapper: ObjectMapper,
    private val classifier: ProcessingFailureClassifier,
    private val meterRegistry: MeterRegistry,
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
        val event = readEvent(payload, key)
        try {
            when (settlementService.apply(event)) {
                ApplyResult.APPLIED ->
                    log.debug("정산 반영 orderNo={} eventId={}", event.orderNo, event.eventId)

                ApplyResult.DUPLICATE ->
                    log.info("이미 처리된 이벤트(멱등키 존재). 건너뛴다. orderNo={} eventId={}", event.orderNo, event.eventId)
            }
        } catch (ex: Exception) {
            fail(event, ex)
        }
    }

    private fun readEvent(payload: String, key: String?): OrderPlaced =
        try {
            objectMapper.readValue(payload, OrderPlaced::class.java)
        } catch (ex: Exception) {
            throw PermanentEventException(
                "OrderPlaced 역직렬화 실패. 재시도해도 같으므로 DLT로 보낸다. key=${key.orEmpty()}",
                ex,
            )
        }

    private fun fail(event: OrderPlaced, ex: Exception) {
        val kind = classifier.classify(ex)
        meterRegistry.counter(FAILURE_METRIC, "classification", kind.name.lowercase()).increment()
        when (kind) {
            FailureKind.ALREADY_APPLIED -> log.warn(
                "이미 반영된 이벤트로 확인됐다. offset을 커밋한다. orderNo={} eventId={}",
                event.orderNo,
                event.eventId,
                ex,
            )

            FailureKind.PERMANENT -> throw PermanentEventException(
                "영구 오류. 재시도하지 않고 DLT로 보낸다. orderNo=${event.orderNo}",
                ex,
            )

            else -> throw RetryableEventException(
                kind,
                "재시도 대상 오류($kind). orderNo=${event.orderNo}",
                ex,
            )
        }
    }

    companion object {
        const val FAILURE_METRIC = "payrecon.settlement.event.failures"
    }
}
