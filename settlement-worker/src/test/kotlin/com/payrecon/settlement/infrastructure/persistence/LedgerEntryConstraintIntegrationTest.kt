package com.payrecon.settlement.infrastructure.persistence

import com.payrecon.settlement.domain.LedgerEntry
import com.payrecon.settlement.domain.LedgerEntryType
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Disabled
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.dao.DataIntegrityViolationException
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import java.time.Instant
import java.time.LocalDate
import java.util.UUID

/**
 * 통합 테스트. **이 작업 환경에는 도커가 없어 실행하지 않았다**(@Disabled).
 * 도커가 있는 곳에서 주석을 풀고 돌리면, 서비스 코드가 아니라 DB 제약이 중복을 막는지 확인할 수 있다.
 *
 * 확인하려는 것: 같은 (source_event_id, entry_type) 원장 행을 두 번 넣으면
 * DataIntegrityViolationException이 나는가. 이게 성립해야 멱등 처리가 뚫려도 돈이 두 번 잡히지 않는다.
 */
@Disabled("환경에 도커 없음 — Docker가 있는 로컬/CI에서만 실행한다.")
@SpringBootTest
@Testcontainers
class LedgerEntryConstraintIntegrationTest {
    companion object {
        @Container
        @JvmStatic
        val postgres: PostgreSQLContainer<*> = PostgreSQLContainer("postgres:16-alpine")
            .withDatabaseName("payrecon")
            .withUsername("payrecon")
            .withPassword("payrecon")
    }

    @Autowired
    private lateinit var ledger: LedgerRepositoryAdapter

    @Test
    fun `같은 이벤트의 같은 종류 원장 행은 두 번 들어가지 않는다`() {
        val sourceEventId = UUID.randomUUID()
        val entry = LedgerEntry(
            orderNo = "ORD-IT-0001",
            sellerId = 7L,
            entryType = LedgerEntryType.SALE,
            amount = 19_800L,
            currency = "KRW",
            settlementDate = LocalDate.of(2026, 12, 10),
            sourceEventId = sourceEventId,
            occurredAt = Instant.parse("2026-12-10T12:00:00Z"),
            createdAt = Instant.parse("2026-12-10T12:00:01Z"),
        )
        ledger.saveAll(listOf(entry))

        val duplicate = LedgerEntry(
            orderNo = entry.orderNo,
            sellerId = entry.sellerId,
            entryType = entry.entryType,
            amount = entry.amount,
            currency = entry.currency,
            settlementDate = entry.settlementDate,
            sourceEventId = sourceEventId,
            occurredAt = entry.occurredAt,
            createdAt = entry.createdAt,
        )

        try {
            ledger.saveAll(listOf(duplicate))
        } catch (ex: DataIntegrityViolationException) {
            assertThat(ex.message).contains("uk_ledger_entry_source")
            return
        }
        throw AssertionError("유니크 제약이 중복 원장 행을 막지 못했다.")
    }
}
