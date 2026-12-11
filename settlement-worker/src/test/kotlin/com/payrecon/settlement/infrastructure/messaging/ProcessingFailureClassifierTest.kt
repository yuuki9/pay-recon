package com.payrecon.settlement.infrastructure.messaging

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.ObjectMapper
import com.payrecon.settlement.application.failure.FailureKind
import com.payrecon.settlement.application.failure.PermanentEventException
import com.payrecon.settlement.application.failure.RetryableEventException
import org.assertj.core.api.Assertions.assertThat
import org.hibernate.exception.ConstraintViolationException
import org.junit.jupiter.api.Test
import org.springframework.dao.CannotAcquireLockException
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.dao.OptimisticLockingFailureException
import org.springframework.kafka.listener.ListenerExecutionFailedException
import java.sql.SQLException

class ProcessingFailureClassifierTest {
    private val sut = ProcessingFailureClassifier()

    @Test
    fun `정산 유니크 위반은 중복이 아니라 경합으로 분류한다`() {
        // D2의 원인: 이 예외를 "중복 소비"로 오인해 ack한 것이 이벤트 1건 유실로 이어졌다.
        val violation = DataIntegrityViolationException(
            "could not execute statement [ERROR: duplicate key value violates unique constraint " +
                "\"${ProcessingFailureClassifier.SETTLEMENT_UNIQUE}\"]",
        )

        assertThat(sut.classify(asContainerException(violation))).isEqualTo(FailureKind.CONTENTION)
    }

    @Test
    fun `Hibernate 예외에 실린 제약 이름만으로도 정산 경합을 알아본다`() {
        // 메시지에 이름이 없어도 Hibernate 6는 제약 이름을 따로 들고 있다.
        val violation = DataIntegrityViolationException(
            "could not execute statement",
            ConstraintViolationException(
                "could not execute statement",
                SQLException("duplicate key value violates unique constraint"),
                ProcessingFailureClassifier.SETTLEMENT_UNIQUE,
            ),
        )

        assertThat(sut.classify(asContainerException(violation))).isEqualTo(FailureKind.CONTENTION)
    }

    @Test
    fun `멱등키와 원장 유니크 위반만 이미 반영된 이벤트로 본다`() {
        val processed = DataIntegrityViolationException(
            "duplicate key value violates unique constraint \"${ProcessingFailureClassifier.PROCESSED_EVENT_UNIQUE}\"",
        )
        val ledger = DataIntegrityViolationException(
            "duplicate key value violates unique constraint \"${ProcessingFailureClassifier.LEDGER_UNIQUE}\"",
        )

        assertThat(sut.classify(asContainerException(processed))).isEqualTo(FailureKind.ALREADY_APPLIED)
        assertThat(sut.classify(asContainerException(ledger))).isEqualTo(FailureKind.ALREADY_APPLIED)
    }

    @Test
    fun `이름을 모르는 유니크 위반은 버리지 않고 경합으로 재시도한다`() {
        val unknownUnique = DataIntegrityViolationException(
            "duplicate key value violates unique constraint \"uk_something_else\"",
            SQLException("duplicate key value violates unique constraint", ProcessingFailureClassifier.UNIQUE_SQL_STATE),
        )

        assertThat(sut.classify(asContainerException(unknownUnique))).isEqualTo(FailureKind.CONTENTION)
    }

    @Test
    fun `유니크가 아닌 무결성 위반은 데이터 문제로 보고 영구 오류로 둔다`() {
        val notNull = DataIntegrityViolationException(
            "null value in column \"order_no\" violates not-null constraint",
            SQLException("null value in column \"order_no\" violates not-null constraint", "23502"),
        )

        assertThat(sut.classify(asContainerException(notNull))).isEqualTo(FailureKind.PERMANENT)
    }

    @Test
    fun `낙관적 락과 잠금 경합은 경합으로 분류한다`() {
        assertThat(sut.classify(OptimisticLockingFailureException("Row was updated by another transaction")))
            .isEqualTo(FailureKind.CONTENTION)
        assertThat(sut.classify(CannotAcquireLockException("could not obtain lock")))
            .isEqualTo(FailureKind.CONTENTION)
    }

    @Test
    fun `깨진 payload는 재시도하지 않는 영구 오류다`() {
        val parseFailure = ObjectMapper()
            .runCatching { readValue("{\"a\":", Map::class.java) }
            .exceptionOrNull()

        assertThat(parseFailure).isInstanceOf(JsonProcessingException::class.java)
        assertThat(sut.classify(requireNotNull(parseFailure))).isEqualTo(FailureKind.PERMANENT)
    }

    @Test
    fun `설명할 수 없는 예외는 일시 장애로 보고 재시도한다`() {
        assertThat(sut.classify(RuntimeException("connection reset"))).isEqualTo(FailureKind.TRANSIENT)
    }

    @Test
    fun `리스너가 실어 보낸 분류를 그대로 따른다`() {
        val retryable = RetryableEventException(FailureKind.CONTENTION, "재시도 대상")

        assertThat(sut.classify(asContainerException(retryable))).isEqualTo(FailureKind.CONTENTION)
        assertThat(sut.classify(PermanentEventException("영구 오류", RuntimeException("cause"))))
            .isEqualTo(FailureKind.PERMANENT)
    }

    /** 컨테이너가 리스너 예외를 감싸서 넘기는 모양 그대로 만든다. */
    private fun asContainerException(cause: Exception): Exception =
        ListenerExecutionFailedException("Listener failed", "settlement-worker", cause)
}
