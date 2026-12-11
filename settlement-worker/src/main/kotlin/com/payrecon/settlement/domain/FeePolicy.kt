package com.payrecon.settlement.domain

import java.math.BigDecimal
import java.math.RoundingMode

/**
 * 수수료 계산. 정산 금액을 만들 때마다 같은 반올림 규칙을 써야 대사가 맞는다.
 *
 * BigDecimal로 곱한 뒤 원 단위에서 HALF_UP 반올림한다.
 * (double/float를 쓰지 않는 이유: 0.033처럼 이진수로 정확히 표현되지 않는 비율에서 오차가 누적된다.)
 * 반올림 방향(셀러 유리/불리)은 계약으로 정해지는 값이라 여기서는 예시로 HALF_UP을 쓴다.
 *
 * 도메인 순수 클래스로 두고 스프링 빈 등록은 infrastructure/config에서 한다(도메인이 설정을 모르게).
 */
class FeePolicy(
    private val feeRate: BigDecimal,
) {
    init {
        require(feeRate >= BigDecimal.ZERO) { "수수료율은 0 이상이어야 한다. 입력값: $feeRate" }
    }

    fun feeFor(grossAmount: Long): Long {
        require(grossAmount >= 0) { "매출 금액은 0 이상이어야 한다. 입력값: $grossAmount" }
        val fee = BigDecimal.valueOf(grossAmount)
            .multiply(feeRate)
            .setScale(0, RoundingMode.HALF_UP)
        return fee.longValueExact()
    }
}
