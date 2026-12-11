package com.payrecon.settlement.domain

import java.time.Instant
import java.time.LocalDate

/** PG 정산 파일의 한 행. 금액은 원 단위 정수(Long)로 읽는다. */
data class PgSettlementRow(
    val orderNo: String,
    val amount: Long,
    val fee: Long,
    val currency: String,
    val paidAt: Instant,
)

data class PgSettlementFile(
    val fileName: String,
    val reconDate: LocalDate,
    val rows: List<PgSettlementRow>,
)

/** 원장에서 주문번호 단위로 접은 매출 합계. 대사 비교의 왼쪽 항이다. */
data class LedgerSnapshot(
    val orderNo: String,
    val amount: Long,
    val currency: String,
)
