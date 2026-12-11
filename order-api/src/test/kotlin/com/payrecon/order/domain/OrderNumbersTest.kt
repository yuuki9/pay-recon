package com.payrecon.order.domain

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.concurrent.Callable
import java.util.concurrent.Executors

class OrderNumbersTest {
    @Test
    fun `같은 시각에 병렬로 대량 생성해도 주문번호가 겹치지 않는다`() {
        val now = Instant.parse("2026-12-11T14:59:59Z")
        val threadCount = 8
        val perThread = 25_000
        val pool = Executors.newFixedThreadPool(threadCount)
        val generated = try {
            val tasks: List<Callable<List<String>>> = (0 until threadCount).map { _ ->
                Callable { (0 until perThread).map { OrderNumbers.newOrderNo(now) } }
            }
            pool.invokeAll(tasks).flatMap { future -> future.get() }
        } finally {
            pool.shutdown()
        }

        assertThat(generated).hasSize(threadCount * perThread)
        assertThat(generated.toSet()).hasSize(generated.size)
        assertThat(generated).allMatch { number -> ORDER_NO.matches(number) }
        assertThat(generated).allMatch { number -> number.length <= OrderNumbers.MAX_LENGTH }
    }

    @Test
    fun `날짜 부분은 한국 날짜로 붙고 전체 길이는 컬럼 안에 들어온다`() {
        val justBeforeMidnight = OrderNumbers.newOrderNo(Instant.parse("2026-12-11T14:59:59Z"))
        val justAfterMidnight = OrderNumbers.newOrderNo(Instant.parse("2026-12-11T15:00:00Z"))

        assertThat(justBeforeMidnight).startsWith("ORD-20261211-")
        assertThat(justAfterMidnight).startsWith("ORD-20261212-")
        assertThat(justBeforeMidnight).hasSize(39)
    }

    @Test
    fun `같은 시각과 같은 난수면 같은 주문번호가 나온다`() {
        val now = Instant.parse("2026-12-11T05:00:00Z")
        val random = { ByteArray(10) { index -> index.toByte() } }

        assertThat(OrderNumbers.newOrderNo(now, random)).isEqualTo(OrderNumbers.newOrderNo(now, random))
    }

    @Test
    fun `ULID는 타임스탬프와 난수를 Crockford Base32 26자로 적는다`() {
        assertThat(Ulid.generate(0L, ByteArray(10))).isEqualTo("0".repeat(Ulid.LENGTH))
        assertThat(Ulid.generate(Ulid.MAX_TIME_MILLIS, ByteArray(10) { 0xFF.toByte() }))
            .isEqualTo("7" + "Z".repeat(Ulid.LENGTH - 1))
    }

    companion object {
        /** 기존 8자리 hex 형식이 아니라 ULID 접미사(26자) 형식인지까지 본다. */
        private val ORDER_NO = Regex("ORD-\\d{8}-[0-9A-HJKMNP-TV-Z]{26}")
    }
}
