package com.payrecon.settlement.application.failure

/**
 * 재시도해도 결과가 같은 오류. 컨테이너의 재시도 없이 곧바로 DLT로 보낸다.
 * 깨진 payload(역직렬화 실패)가 대표적이다.
 */
class PermanentEventException(
    message: String,
    cause: Throwable? = null,
) : RuntimeException(message, cause)

/**
 * 재시도 대상 오류. 분류를 예외 자체에 실어, DLT 헤더와 백오프 정책이 같은 판단을 쓰게 한다.
 *
 * 경합([FailureKind.CONTENTION])은 짧은 백오프로, 일시 장애([FailureKind.TRANSIENT])는 조금 긴 백오프로 재시도한다.
 */
class RetryableEventException(
    val kind: FailureKind,
    message: String,
    cause: Throwable? = null,
) : RuntimeException(message, cause)
