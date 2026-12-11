package com.payrecon.settlement.application.config

import org.springframework.boot.context.properties.ConfigurationProperties
import java.math.BigDecimal

@ConfigurationProperties(prefix = "payrecon.settlement")
data class SettlementProperties(
    val topic: String = "order.placed.v1",
    val feeRate: BigDecimal = BigDecimal("0.033"),
)

@ConfigurationProperties(prefix = "payrecon.recon")
data class ReconProperties(
    /** PG 정산 CSV가 놓이는 디렉터리. 파일명 규칙은 pg_settlement_yyyyMMdd.csv */
    val pgFileDirectory: String = "./sample-data",
    /** 기본값은 매일 00:10 (Asia/Seoul). 전날자 데이터를 대사한다. */
    val cron: String = "0 10 0 * * *",
)
