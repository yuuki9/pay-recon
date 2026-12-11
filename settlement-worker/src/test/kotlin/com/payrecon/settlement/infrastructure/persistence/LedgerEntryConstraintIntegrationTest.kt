package com.payrecon.settlement.infrastructure.persistence

import com.payrecon.settlement.domain.LedgerEntry
import com.payrecon.settlement.domain.LedgerEntryType
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.catchThrowable
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import java.time.Instant
import java.time.LocalDate
import java.util.UUID

/**
 * 통합 테스트. **도커가 없는 환경에서는 클래스 전체가 skip**되고(@Testcontainers(disabledWithoutDocker = true)),
 * 도커가 있는 CI에서는 실제 Postgres에서 실행된다. skip과 실행을 섞지 않으려고 @Disabled는 쓰지 않는다.
 *
 * 이 테스트가 함께 확인하는 것:
 * - Flyway 마이그레이션과 `ddl-auto: validate`가 실제 Postgres 16에서 통과하는지(컨텍스트 기동 자체로 증명)
 * - 같은 (source_event_id, entry_type) 원장 행을 두 번 넣으면 DB 유니크 제약이 막는지.
 *   이게 성립해야 서비스 코드의 멱등 처리가 뚫려도 돈이 두 번 잡히지 않는다.
 */
@SpringBootTest(properties = ["spring.kafka.listener.auto-startup=false"])
@Testcontainers(disabledWithoutDocker = true)
class LedgerEntryConstraintIntegrationTest {
    companion object {
        @Container
        @JvmStatic
        val postgres: PostgreSQLContainer<*> = PostgreSQLContainer("postgres:16-alpine")
            .withDatabaseName("payrecon")
            .withUsername("payrecon")
            // 테스트 전용 임시 비밀번호. 운영 자격증명이 아니다.
            .withPassword("payrecon-it-only")

        @JvmStatic
        @DynamicPropertySource
        fun registerProperties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url") { postgres.jdbcUrl }
            registry.add("spring.datasource.username") { postgres.username }
            registry.add("spring.datasource.password") { postgres.password }
        }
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

        val thrown = catchThrowable { ledger.saveAll(listOf(duplicate)) }

        assertThat(thrown).isInstanceOf(DataIntegrityViolationException::class.java)
        assertThat(thrown!!.message).contains("uk_ledger_entry_source")
        // 진 쪽 트랜잭션은 통째로 롤백된다. 반쯤 반영된 행이 남지 않는다.
        assertThat(ledger.findBySettlementDate(entry.settlementDate)).hasSize(1)
    }
}
