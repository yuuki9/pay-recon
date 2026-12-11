package com.payrecon.settlement.infrastructure.config

import com.payrecon.settlement.application.config.SettlementProperties
import com.payrecon.settlement.domain.FeePolicy
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
class FeePolicyConfig {
    /** 수수료율은 설정에서만 바뀌고, 계산 규칙은 도메인(`FeePolicy`)에 둔다. */
    @Bean
    fun feePolicy(properties: SettlementProperties): FeePolicy = FeePolicy(properties.feeRate)
}
