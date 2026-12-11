package com.payrecon.settlement.infrastructure.messaging

import com.fasterxml.jackson.core.JsonProcessingException
import com.payrecon.settlement.application.failure.FailureKind
import com.payrecon.settlement.application.failure.PermanentEventException
import com.payrecon.settlement.application.failure.RetryableEventException
import org.hibernate.exception.ConstraintViolationException as HibernateConstraintViolationException
import org.springframework.dao.CannotAcquireLockException
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.dao.OptimisticLockingFailureException
import org.springframework.dao.PessimisticLockingFailureException
import org.springframework.stereotype.Component
import java.sql.SQLException

/**
 * 예외 하나를 [FailureKind]로 옮긴다. 리스너(ack 여부)와 백오프 정책이 모두 이 판단을 쓴다.
 *
 * 판단 순서:
 * 1. 우리가 분류를 실어 던진 예외([PermanentEventException], [RetryableEventException])는 그 분류를 따른다.
 * 2. 낙관적/비관적 락, 직렬화 실패(SQLState 40001·40P01)는 경합이다.
 * 3. 제약 위반은 **제약 이름**으로 가른다. 정산 유니크 위반은 경합이고, processed_event·원장 유니크 위반만
 *    "이미 반영됨"이다. 이름이 Hibernate 예외에 실려 오면 그것을 먼저 믿고, 없으면 메시지에서 찾는다.
 * 4. 이름을 모르는 유니크 위반(23505)은 경합으로 보고 재시도한다 — 정산 경합을 놓쳐 버리는 쪽이 더 나쁘다.
 *    그 밖의 무결성 위반(NOT NULL 등)은 데이터 문제이므로 영구 오류다.
 * 5. 깨진 payload(Jackson)는 영구 오류다.
 * 6. 나머지는 일시 장애로 본다(재시도 후 DLT).
 */
@Component
class ProcessingFailureClassifier {
    fun classify(thrown: Throwable): FailureKind {
        val chain = causeChain(thrown)
        return when {
            chain.any { it is PermanentEventException } -> FailureKind.PERMANENT
            chain.any { it is RetryableEventException } -> chain.filterIsInstance<RetryableEventException>().first().kind
            chain.any { isLockConflict(it) } -> FailureKind.CONTENTION
            chain.any { it is JsonProcessingException } -> FailureKind.PERMANENT
            else -> constraintName(chain)?.let { kindOfConstraint(it) } ?: unknownKind(chain)
        }
    }

    private fun isLockConflict(thrown: Throwable): Boolean = when {
        thrown is OptimisticLockingFailureException -> true
        thrown is PessimisticLockingFailureException -> true
        thrown is CannotAcquireLockException -> true
        thrown is SQLException -> CONCURRENCY_SQL_STATES.contains(thrown.sqlState)
        else -> false
    }

    private fun kindOfConstraint(name: String): FailureKind = when (name) {
        SETTLEMENT_UNIQUE -> FailureKind.CONTENTION
        PROCESSED_EVENT_UNIQUE, LEDGER_UNIQUE -> FailureKind.ALREADY_APPLIED
        else -> FailureKind.PERMANENT
    }

    private fun unknownKind(chain: List<Throwable>): FailureKind = when {
        chain.any { it is DataIntegrityViolationException } && hasSqlState(chain, UNIQUE_SQL_STATE) -> FailureKind.CONTENTION
        chain.any { it is DataIntegrityViolationException } -> FailureKind.PERMANENT
        else -> FailureKind.TRANSIENT
    }

    /**
     * 원인 사슬에서 제약 이름을 찾는다.
     * Hibernate 6는 예외에 제약 이름을 실어 주므로 그것을 먼저 쓰고, 없으면 드러난 메시지에서 찾는다.
     */
    private fun constraintName(chain: List<Throwable>): String? =
        chain.filterIsInstance<HibernateConstraintViolationException>()
            .firstNotNullOfOrNull { violation -> violation.constraintName }
            ?: chain.mapNotNull { it.message }
                .flatMap { message -> KNOWN_CONSTRAINTS.filter { message.contains(it) } }
                .firstOrNull()

    private fun hasSqlState(chain: List<Throwable>, state: String): Boolean =
        chain.any { it is SQLException && state == it.sqlState }

    private fun causeChain(thrown: Throwable): List<Throwable> {
        val chain = mutableListOf<Throwable>()
        var current: Throwable? = thrown
        while (current != null && chain.size < MAX_CAUSE_DEPTH && !chain.contains(current)) {
            chain += current
            current = current.cause
        }
        return chain
    }

    companion object {
        const val SETTLEMENT_UNIQUE = "uk_settlement_seller_date"
        const val PROCESSED_EVENT_UNIQUE = "uk_processed_event_group_event"
        const val LEDGER_UNIQUE = "uk_ledger_entry_source"

        /** PostgreSQL unique_violation. 이름을 모르는 유니크 위반을 경합으로 볼 때 쓴다. */
        const val UNIQUE_SQL_STATE = "23505"

        private val KNOWN_CONSTRAINTS = listOf(SETTLEMENT_UNIQUE, PROCESSED_EVENT_UNIQUE, LEDGER_UNIQUE)

        /** PostgreSQL serialization_failure(40001)과 deadlock_detected(40P01). */
        private val CONCURRENCY_SQL_STATES = setOf("40001", "40P01")
        private const val MAX_CAUSE_DEPTH = 20
    }
}
