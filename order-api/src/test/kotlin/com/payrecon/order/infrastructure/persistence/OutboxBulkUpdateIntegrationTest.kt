package com.payrecon.order.infrastructure.persistence

import com.payrecon.order.application.port.OutboxRepository
import com.payrecon.order.domain.OutboxStatus
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.RowMapper
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import java.sql.Timestamp
import java.time.Instant
import java.util.UUID

/**
 * 발행 성공분을 한 번에 PUBLISHED로 바꾸는 벌크 UPDATE JPQL을 실제 Postgres에서 실행해 검증한다.
 *
 * 왜 필요한가: JPQL은 컴파일 단계에서 검증되지 않는다. Spring Data JPA가 컨텍스트를 만들 때 리포지토리
 * 쿼리를 파싱·검증하므로, 잘못된 쿼리는 order-api 기동 자체를 죽인다. PR #4의 CI에서는 settlement-worker
 * 테스트가 빌드 캐시로 건너뛰어져(FROM-CACHE) 새 쿼리가 실행된다는 증거가 없었다. 이 테스트는
 * `@DataJpaTest` 슬라이스로 컨텍스트를 띄우면서 Flyway 마이그레이션과 `ddl-auto: validate`까지
 * 실제 Postgres 16에서 통과시키고, 이어서 쿼리를 직접 실행한다.
 *
 * 대상 쿼리(`OutboxEventJpaRepository.markPublished`):
 * `update OutboxEvent e set e.status = :published, e.publishedAt = :publishedAt where e.id in :ids and e.status = :pending`
 *
 * 상태 확인은 JdbcTemplate(원시 SQL)로 한다. 영속성 컨텍스트와 1차 캐시를 거치지 않으므로 벌크 UPDATE가
 * DB에 실제로 반영됐는지를 그대로 본다(벌크 UPDATE는 영속성 컨텍스트를 우회한다).
 */
@DataJpaTest(
    properties = [
        // 운영(application.yml)과 같은 스키마 검증. @DataJpaTest 기본값으로 덮이지 않게 명시한다.
        "spring.jpa.hibernate.ddl-auto=validate",
    ],
)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import(OutboxRepositoryAdapter::class)
@Testcontainers(disabledWithoutDocker = true)
class OutboxBulkUpdateIntegrationTest {
    @Autowired
    private lateinit var outbox: OutboxRepository

    @Autowired
    private lateinit var jpa: OutboxEventJpaRepository

    @Autowired
    private lateinit var jdbc: JdbcTemplate

    @Test
    fun `컨텍스트가 실제 Postgres에서 Flyway 마이그레이션과 스키마 검증을 통과한다`() {
        // 컨텍스트가 떴다는 것 자체가 Flyway 적용 + ddl-auto: validate 통과의 증거다.
        // 여기서는 마이그레이션이 실제로 이 DB에 적용됐다는 것만 못 박는다.
        assertThat(count("select count(*) from flyway_order_api")).isEqualTo(1)
        assertThat(count("select count(*) from outbox_event")).isEqualTo(0)
    }

    @Test
    fun `PENDING 여러 건을 한 번의 UPDATE로 PUBLISHED 처리하고 published_at을 채운다`() {
        val ids = listOf(insertPending("ORD-IT-1001"), insertPending("ORD-IT-1002"), insertPending("ORD-IT-1003"))
        val publishedAt = Instant.parse("2026-12-11T12:00:00Z")

        outbox.markPublished(ids, publishedAt)

        val rows = rows(ids)
        assertThat(rows).hasSize(3)
        assertThat(rows.map { it.status }).containsOnly(OutboxStatus.PUBLISHED.name)
        assertThat(rows.map { it.publishedAt }).containsOnly(publishedAt)
        // 발행된 행은 폴러의 다음 조회에서 다시 잡히지 않는다.
        assertThat(pendingIds()).doesNotContainAnyElementsOf(ids)
    }

    @Test
    fun `이미 PUBLISHED인 행은 PENDING 조건 때문에 덮어쓰지 않고 DEAD도 되살리지 않는다`() {
        val alreadyPublished = insertPending("ORD-IT-2001")
        val dead = insertPending("ORD-IT-2002")
        val pending = insertPending("ORD-IT-2003")
        // 조회와 갱신 사이에 다른 폴러가 먼저 처리한 상황을 만든다.
        val firstPublisherAt = Instant.parse("2026-12-11T11:00:00Z")
        jdbc.update(
            "update outbox_event set status = 'PUBLISHED', published_at = ? where id = ?",
            Timestamp.from(firstPublisherAt),
            alreadyPublished,
        )
        jdbc.update(
            "update outbox_event set status = 'DEAD', attempt_count = 5, last_error = 'kafka down' where id = ?",
            dead,
        )

        val publishedAt = Instant.parse("2026-12-11T12:00:00Z")
        outbox.markPublished(listOf(alreadyPublished, dead, pending), publishedAt)

        // PENDING이던 행만 바뀐다.
        assertThat(row(pending).status).isEqualTo(OutboxStatus.PUBLISHED.name)
        assertThat(row(pending).publishedAt).isEqualTo(publishedAt)
        // 먼저 처리한 폴러의 published_at을 늦은 폴러가 덮어쓰지 않는다.
        assertThat(row(alreadyPublished).publishedAt).isEqualTo(firstPublisherAt)
        // 재시도 한도를 넘겨 DEAD가 된 행이 PUBLISHED로 되살아나지 않는다.
        assertThat(row(dead).status).isEqualTo(OutboxStatus.DEAD.name)
        assertThat(row(dead).publishedAt).isNull()
        assertThat(row(dead).lastError).isEqualTo("kafka down")
    }

    @Test
    fun `없는 id가 섞여 있어도 예외 없이 존재하는 PENDING 행만 갱신한다`() {
        val first = insertPending("ORD-IT-3001")
        val second = insertPending("ORD-IT-3002")
        val missing = 9_000_000_000L
        val publishedAt = Instant.parse("2026-12-11T12:00:00Z")

        outbox.markPublished(listOf(first, missing, second), publishedAt)

        assertThat(rows(listOf(first, second)).map { it.status }).containsOnly(OutboxStatus.PUBLISHED.name)
        assertThat(rows(listOf(first, second)).map { it.publishedAt }).containsOnly(publishedAt)
        assertThat(count("select count(*) from outbox_event")).isEqualTo(2)
    }

    @Test
    fun `갱신된 행 수를 반환하고 같은 id를 다시 넘기면 0건이다`() {
        val first = insertPending("ORD-IT-4001")
        val second = insertPending("ORD-IT-4002")
        val publishedAt = Instant.parse("2026-12-11T12:00:00Z")

        val updated = jpa.markPublished(
            ids = listOf(first, second, 9_000_000_001L),
            published = OutboxStatus.PUBLISHED,
            publishedAt = publishedAt,
            pending = OutboxStatus.PENDING,
        )
        // 존재하지 않는 1건은 세지 않는다. 조건에 걸린 PENDING 2건만 반영된다.
        assertThat(updated).isEqualTo(2)

        // 같은 배치를 두 폴러가 동시에 처리한 경우: 두 번째 UPDATE는 아무 행도 바꾸지 않는다.
        val secondCall = jpa.markPublished(
            ids = listOf(first, second),
            published = OutboxStatus.PUBLISHED,
            publishedAt = Instant.parse("2026-12-11T12:00:01Z"),
            pending = OutboxStatus.PENDING,
        )
        assertThat(secondCall).isEqualTo(0)
        assertThat(rows(listOf(first, second)).map { it.publishedAt }).containsOnly(publishedAt)
    }

    private fun insertPending(aggregateId: String): Long {
        val eventId = UUID.randomUUID()
        return jdbc.queryForObject(
            """
            insert into outbox_event
                (event_id, aggregate_type, aggregate_id, event_type, payload, status, attempt_count, occurred_at)
            values (?, 'ORDER', ?, 'OrderPlaced', ?, 'PENDING', 0, ?)
            returning id
            """.trimIndent(),
            Long::class.java,
            eventId,
            aggregateId,
            """{"orderNo":"$aggregateId"}""",
            Timestamp.from(Instant.parse("2026-12-11T11:59:00Z")),
        ) ?: error("outbox_event insert가 id를 돌려주지 않았다")
    }

    private fun row(id: Long): Row = jdbc.queryForObject(
        "select status, published_at, last_error from outbox_event where id = ?",
        RowMapper<Row> { rs, _ ->
            Row(
                status = rs.getString("status"),
                publishedAt = rs.getTimestamp("published_at")?.toInstant(),
                lastError = rs.getString("last_error"),
            )
        },
        id,
    ) ?: error("outbox_event id=$id 행이 없다")

    private fun rows(ids: List<Long>): List<Row> = ids.map(::row)

    private fun count(sql: String): Int =
        jdbc.queryForObject(sql, Int::class.java) ?: error("count 쿼리가 값을 돌려주지 않았다: $sql")

    private fun pendingIds(): List<Long> =
        jdbc.queryForList("select id from outbox_event where status = 'PENDING'", Long::class.java)

    private data class Row(
        val status: String,
        val publishedAt: Instant?,
        val lastError: String?,
    )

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
}
