package com.payrecon.settlement.application.failure

/**
 * 리스너가 예외를 만났을 때의 분류.
 *
 * 이 프로젝트에서 "중복 소비"라고 부를 수 있는 증거는 processed_event(멱등키) 행 하나뿐이다.
 * 정산 테이블의 유니크 위반은 중복이 아니라 경합이므로 여기서 [CONTENTION]으로 갈라진다.
 * D2(정산 이벤트 1건 유실)는 이 구분이 없어서 유니크 위반을 "중복"으로 오인해 ack한 데서 시작했다.
 */
enum class FailureKind {
    /** processed_event·원장 제약이 "이미 반영된 이벤트"임을 증명한 경우. 재시도하지 않고 offset을 커밋한다. */
    ALREADY_APPLIED,

    /** 같은 셀러·일자 정산 행에 대한 동시 경합(유니크 위반)과 낙관적 락 충돌. 짧은 백오프로 재시도한다. */
    CONTENTION,

    /** DB·브로커 같은 일시 장애. 지수 백오프로 재시도한다. */
    TRANSIENT,

    /** 다시 시도해도 결과가 같은 오류(깨진 payload, 설명할 수 없는 제약 위반). 재시도 없이 DLT로 보낸다. */
    PERMANENT,
}
