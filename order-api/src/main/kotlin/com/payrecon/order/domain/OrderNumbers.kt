package com.payrecon.order.domain

import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter
import java.util.UUID

object OrderNumbers {
    private val DATE = DateTimeFormatter.ofPattern("yyyyMMdd")
    private val KST: ZoneId = ZoneId.of("Asia/Seoul")

    /**
     * 사람이 읽을 수 있는 주문번호. 예: ORD-20261211-8F3A2C1B
     * 중복 가능성을 0으로 만들 수는 없으므로 orders.order_no 유니크 제약이 최종 방어선이다.
     */
    fun newOrderNo(now: Instant, random: () -> UUID = { UUID.randomUUID() }): String {
        val date = DATE.format(now.atZone(KST))
        val suffix = random().toString().replace("-", "").take(8).uppercase()
        return "ORD-$date-$suffix"
    }
}
