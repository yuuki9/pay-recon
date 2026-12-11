package com.payrecon.order.domain

import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter

object OrderNumbers {
    private val DATE = DateTimeFormatter.ofPattern("yyyyMMdd")
    private val KST: ZoneId = ZoneId.of("Asia/Seoul")
    private const val PREFIX = "ORD-"

    /** orders.order_no 컬럼 길이(varchar(40)). 생성 형식은 이 안에 들어와야 한다. */
    const val MAX_LENGTH = 40

    /**
     * 사람이 읽을 수 있는 주문번호. 예: ORD-20261211-01JCM4Q8Z3VK9T2R5X7B4D6F8H
     *
     * 날짜는 한국 날짜(사람이 읽는 부분), 26자 접미사는 ULID(48비트 시각 + 80비트 난수)다.
     * 접미사는 32비트 난수였을 때 7만 건대에서 충돌이 실제로 났고(D1, uk_orders_order_no 위반 → HTTP 500),
     * ULID로 바꿔 같은 초에 대량 생성해도 겹치지 않는다. 형식은 문자열 그대로다. 이미 저장된
     * `ORD-yyyyMMdd-XXXXXXXX` 주문번호를 해석하는 코드가 없으므로 기존 데이터와도 부딪히지 않는다.
     */
    fun newOrderNo(now: Instant, random: () -> ByteArray = Ulid::randomBytes): String {
        val date = DATE.format(now.atZone(KST))
        val orderNo = "$PREFIX$date-${Ulid.generate(now.toEpochMilli(), random())}"
        check(orderNo.length <= MAX_LENGTH) { "주문번호가 컬럼 길이를 넘었다. 길이=${orderNo.length} 값=$orderNo" }
        return orderNo
    }
}
