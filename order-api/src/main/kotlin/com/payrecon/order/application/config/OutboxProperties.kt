package com.payrecon.order.application.config

import org.springframework.boot.context.properties.ConfigurationProperties

/**
 * 아웃박스 폴러 설정.
 *
 * 폴링 한 주기는 "배치 1회 발행 + [pollIntervalMs]" 이고, 배치 발행은 건수와 무관한 왕복 3회
 * (조회 → send 배치 → 성공분 UPDATE)로 끝난다. 그래서 발행 상한은 대략
 * `batchSize ÷ (pollIntervalMs + 배치 처리 시간)` 이다.
 * 기본값(500건, 200ms)이면 배치 처리가 50ms 일 때 [예상] 약 2,000건/초, 즉시 끝나면 최대 2,500건/초.
 * 예전 기본값(100건, 1000ms, 이벤트마다 동기 대기)의 [예상] 상한은 100건/초였다.
 * 자세한 계산과 측정 계획은 docs/load-test.md 4-2절.
 */
@ConfigurationProperties(prefix = "payrecon.outbox")
data class OutboxProperties(
    val topic: String = "order.placed.v1",
    val batchSize: Int = 500,
    val maxAttempts: Int = 5,
)
