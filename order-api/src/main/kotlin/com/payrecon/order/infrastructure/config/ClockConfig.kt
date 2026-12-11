package com.payrecon.order.infrastructure.config

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.time.Clock

@Configuration
class ClockConfig {
    /** 테스트에서 Clock.fixed(...)로 갈아끼우기 위해 빈으로 둔다. */
    @Bean
    fun clock(): Clock = Clock.systemUTC()
}
