package com.payrecon.settlement.infrastructure.config

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.time.Clock

@Configuration
class ClockConfig {
    /** 대사 기준일과 멱등키 TTL 판단에 쓰는 시계. 테스트에서는 고정 시계로 바꾼다. */
    @Bean
    fun clock(): Clock = Clock.systemUTC()
}
