package com.payrecon.order.application.config

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties(prefix = "payrecon.outbox")
data class OutboxProperties(
    val topic: String = "order.placed.v1",
    val batchSize: Int = 100,
    val maxAttempts: Int = 5,
)
