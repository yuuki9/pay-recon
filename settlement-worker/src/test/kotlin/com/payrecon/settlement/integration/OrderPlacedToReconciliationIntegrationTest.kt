package com.payrecon.settlement.integration

import com.fasterxml.jackson.databind.ObjectMapper
import com.payrecon.settlement.application.ReconciliationService
import com.payrecon.settlement.application.SettlementService
import com.payrecon.settlement.domain.DiscrepancyType
import com.payrecon.settlement.domain.LedgerEntryType
import com.payrecon.settlement.domain.ReconReport
import com.payrecon.settlement.domain.ReconStatus
import com.payrecon.settlement.domain.Resolution
import com.payrecon.settlement.domain.event.OrderPlaced
import com.payrecon.settlement.infrastructure.persistence.LedgerEntryJpaRepository
import com.payrecon.settlement.infrastructure.persistence.ProcessedEventJpaRepository
import com.payrecon.settlement.infrastructure.persistence.ReconDiscrepancyJpaRepository
import com.payrecon.settlement.infrastructure.persistence.SettlementJpaRepository
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.common.TopicPartition
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.test.context.EmbeddedKafka
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.util.UUID
import java.util.concurrent.TimeUnit

/**
 * 카프카 → 정산 → 대사 경로를 실제 인프라로 한 번에 검증한다.
 *
 * 흐름: 토픽 `order.placed.v1`에 OrderPlaced JSON 발행 → OrderPlacedListener 소비 →
 * SettlementService가 멱등키·정산 집계·원장 기록 → ReconciliationService가 PG 정산 CSV와 대사 → 리포트/불일치 확인.
 * 단위 테스트는 각 단계를 가짜 저장소로 따로 보지만, 여기서는 그 사이의 배선(직렬화, 컨슈머 ack, 트랜잭션, 스키마)이
 * 실제로 맞물리는지를 본다. Flyway 마이그레이션과 `ddl-auto: validate`도 이 테스트가 도는 동안 실제 Postgres에서 실행된다.
 *
 * 인프라 선택:
 * - DB는 Testcontainers Postgres(운영과 같은 16) — Flyway·유니크 제약·transactions는 진짜 DB에서만 의미가 있다.
 * - Kafka는 spring-kafka-test의 EmbeddedKafka — 이미 testImplementation에 있는 의존성이고(추가 이미지 pull 없음),
 *   브로커 버전이 클라이언트와 같은 3.7.1이며, 컨테이너 기동보다 빠르고 CI에서 덜 흔들린다.
 *   실제 브로커 프로세스에 TCP로 붙는 것은 Testcontainers Kafka와 같다.
 *
 * 이 테스트가 다루지 않는 것: order-api의 아웃박스 → Kafka 발행 경로, docker compose로 띄운 실제 클러스터/다중 인스턴스.
 */
@SpringBootTest(
    properties = [
        // 스케줄러가 테스트 중에 끼어들지 않도록 1월 1일 자정으로 미룬다(대사는 서비스 직접 호출로 돌린다).
        "payrecon.recon.cron=0 0 0 1 1 *",
        "payrecon.retention.cron=0 0 0 1 1 *",
    ],
)
@Testcontainers(disabledWithoutDocker = true)
@EmbeddedKafka(partitions = 3, topics = [OrderPlaced.TOPIC])
class OrderPlacedToReconciliationIntegrationTest {
    @Autowired
    private lateinit var kafkaTemplate: KafkaTemplate<String, String>

    @Autowired
    private lateinit var objectMapper: ObjectMapper

    @Autowired
    private lateinit var reconciliationService: ReconciliationService

    @Autowired
    private lateinit var ledgerEntries: LedgerEntryJpaRepository

    @Autowired
    private lateinit var processedEvents: ProcessedEventJpaRepository

    @Autowired
    private lateinit var settlements: SettlementJpaRepository

    @Autowired
    private lateinit var reconDiscrepancies: ReconDiscrepancyJpaRepository

    @Value("\${spring.kafka.bootstrap-servers}")
    private lateinit var bootstrapServers: String

    @Test
    fun `카프카 이벤트가 정산 집계와 원장을 거쳐 대사 리포트까지 이어진다`() {
        val first = order("ORD-IT-0001", 19_800L, "2026-12-10T12:00:00Z")
        publish(first)
        awaitSales(1)

        // 같은 eventId를 한 번 더 보낸다. at-least-once 재전달을 흉내 내는 것이고, 원장은 늘지 않아야 한다.
        publish(first)
        publish(order("ORD-IT-0002", 18_900L, "2026-12-10T12:05:00Z"))
        publish(order("ORD-IT-0003", 12_000L, "2026-12-10T12:10:00Z"))
        awaitAllRecordsConsumed()

        assertSettlementAndLedger(first)
        writePgSettlementFile()

        val report = reconciliationService.run(RECON_DATE)

        assertReconReport(report)
        assertDiscrepancies(report.id!!)
        assertRerunDoesNotDuplicateAutoCorrection()
    }

    /** 소비가 끝난 뒤의 정산 집계와 원장. 중복 이벤트가 돈을 두 번 잡지 않았는지 본다. */
    private fun assertSettlementAndLedger(duplicated: OrderPlaced) {
        val entries = ledgerEntries.findBySettlementDate(RECON_DATE)
        val sales = entries.filter { it.entryType == LedgerEntryType.SALE }

        // 주문 3건 → 매출 3행 + 수수료 3행. 중복으로 보낸 이벤트는 여기에 더해지지 않는다.
        assertThat(sales.map { it.orderNo })
            .containsExactlyInAnyOrder("ORD-IT-0001", "ORD-IT-0002", "ORD-IT-0003")
        assertThat(entries).hasSize(6)

        // 멱등키도 이벤트당 한 행이다.
        val marked = processedEvents.findAll().filter { it.consumerGroup == SettlementService.CONSUMER_GROUP }
        assertThat(marked).hasSize(3)
        assertThat(marked.map { it.eventId }).contains(duplicated.eventId)

        val settlement = settlements.findBySellerIdAndSettlementDateAndCurrency(SELLER_ID, RECON_DATE, CURRENCY)
        assertThat(settlement).isNotNull()
        assertThat(settlement!!.orderCount).isEqualTo(3)
        assertThat(settlement.grossAmount).isEqualTo(50_700L)
        assertThat(settlement.feeAmount).isEqualTo(1_673L)
        assertThat(settlement.netAmount).isEqualTo(49_027L)
    }

    private fun assertReconReport(report: ReconReport) {
        assertThat(report.status).isEqualTo(ReconStatus.COMPLETED)
        assertThat(report.reconDate).isEqualTo(RECON_DATE)
        assertThat(report.pgFileName).isEqualTo("pg_settlement_20261210.csv")
        // 일치 1건(ORD-IT-0001), 나머지는 불일치 3건.
        assertThat(report.matchedCount).isEqualTo(1)
        assertThat(report.autoCorrectedCount).isEqualTo(1)
        assertThat(report.manualReviewCount).isEqualTo(2)
        assertThat(report.mismatchCount).isEqualTo(3)
        assertThat(report.finishedAt).isNotNull()
    }

    private fun assertDiscrepancies(reportId: Long) {
        val items = reconDiscrepancies.findByReportId(reportId)
        assertThat(items).hasSize(3)

        val amountMismatch = items.single { it.orderNo == "ORD-IT-0002" }
        assertThat(amountMismatch.discrepancyType).isEqualTo(DiscrepancyType.AMOUNT_MISMATCH)
        assertThat(amountMismatch.ledgerAmount).isEqualTo(18_900L)
        assertThat(amountMismatch.pgAmount).isEqualTo(19_900L)
        assertThat(amountMismatch.resolution).isEqualTo(Resolution.MANUAL_REVIEW)

        val missingInPg = items.single { it.orderNo == "ORD-IT-0003" }
        assertThat(missingInPg.discrepancyType).isEqualTo(DiscrepancyType.MISSING_IN_PG)
        assertThat(missingInPg.resolution).isEqualTo(Resolution.MANUAL_REVIEW)

        // PG에만 있는 700원 건은 자동 보정 대상이고, 원장에 ADJUSTMENT로 흔적을 남긴다.
        val pgOnly = items.single { it.orderNo == "ORD-IT-0004" }
        assertThat(pgOnly.discrepancyType).isEqualTo(DiscrepancyType.MISSING_IN_LEDGER)
        assertThat(pgOnly.pgAmount).isEqualTo(700L)
        assertThat(pgOnly.resolution).isEqualTo(Resolution.AUTO_CORRECTED)
        assertThat(adjustmentEntries()).hasSize(1)
        assertThat(adjustmentEntries().single().amount).isEqualTo(700L)
    }

    /** 같은 날짜를 force로 다시 대사해도 자동 보정 엔트리가 두 번 기록되지 않는다. */
    private fun assertRerunDoesNotDuplicateAutoCorrection() {
        val rerun = reconciliationService.run(RECON_DATE, force = true)

        assertThat(rerun.matchedCount).isEqualTo(1)
        assertThat(reconDiscrepancies.findByReportId(rerun.id!!)).hasSize(3)
        assertThat(adjustmentEntries()).hasSize(1)
    }

    private fun adjustmentEntries() =
        ledgerEntries.findBySettlementDate(RECON_DATE).filter { it.entryType == LedgerEntryType.ADJUSTMENT }

    private fun publish(event: OrderPlaced) {
        val payload = objectMapper.writeValueAsString(event)
        kafkaTemplate.send(OrderPlaced.TOPIC, event.orderNo, payload).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS)
    }

    private fun awaitSales(expected: Int) {
        await().atMost(AWAIT_TIMEOUT).pollInterval(POLL_INTERVAL).untilAsserted {
            val sales = ledgerEntries.findBySettlementDate(RECON_DATE).filter { it.entryType == LedgerEntryType.SALE }
            assertThat(sales).hasSize(expected)
        }
    }

    /**
     * 컨슈머 그룹이 토픽의 끝까지 offset을 커밋했는지 확인한다.
     * "발행했으니 처리됐겠지"를 근거로 쓰지 않기 위한 장치다. ack-mode: record라 레코드 하나를 처리하면 바로 커밋된다.
     */
    private fun awaitAllRecordsConsumed() {
        AdminClient.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers)).use { admin ->
            await().atMost(AWAIT_TIMEOUT).pollInterval(POLL_INTERVAL).untilAsserted {
                val partitions = admin.describeTopics(listOf(OrderPlaced.TOPIC)).allTopicNames()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .getValue(OrderPlaced.TOPIC).partitions()
                    .map { TopicPartition(OrderPlaced.TOPIC, it.partition()) }
                val endOffsets = admin.listOffsets(partitions.associateWith { OffsetSpec.latest() }).all()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                val committed = admin.listConsumerGroupOffsets(SettlementService.CONSUMER_GROUP)
                    .partitionsToOffsetAndMetadata()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS)

                val pending = partitions.filter { partition ->
                    endOffsets.getValue(partition).offset() > (committed[partition]?.offset() ?: 0L)
                }
                assertThat(pending).withFailMessage("아직 소비되지 않은 레코드가 있다: %s", pending).isEmpty()
            }
        }
    }

    /** PG 정산 파일. 원장과 일치 1건, 금액 불일치 1건, PG에만 있는 소액 1건을 담는다. */
    private fun writePgSettlementFile() {
        val content = """
            order_no,amount,fee,currency,paid_at
            ORD-IT-0001,19800,653,KRW,2026-12-10T12:00:00Z
            ORD-IT-0002,19900,657,KRW,2026-12-10T12:05:00Z
            ORD-IT-0004,700,23,KRW,2026-12-10T12:20:00Z
        """.trimIndent() + "\n"
        Files.writeString(PG_DIRECTORY.resolve("pg_settlement_20261210.csv"), content, StandardCharsets.UTF_8)
    }

    private fun order(orderNo: String, amount: Long, placedAt: String) = OrderPlaced(
        eventId = UUID.randomUUID(),
        orderNo = orderNo,
        sellerId = SELLER_ID,
        customerId = 42L,
        currency = CURRENCY,
        totalAmount = amount,
        itemCount = 2,
        placedAt = Instant.parse(placedAt),
    )

    companion object {
        /** 정산일은 이벤트의 placedAt을 KST로 본 날짜다. 2026-12-10T12:00Z → 2026-12-10. */
        private val RECON_DATE: LocalDate = LocalDate.of(2026, 12, 10)
        private val AWAIT_TIMEOUT: Duration = Duration.ofSeconds(90)
        private val POLL_INTERVAL: Duration = Duration.ofMillis(200)
        private const val SEND_TIMEOUT_SECONDS = 10L
        private const val ADMIN_TIMEOUT_SECONDS = 10L
        private const val SELLER_ID = 7L
        private const val CURRENCY = "KRW"

        /** PG CSV를 넣어 둘 임시 디렉터리. 앱의 pg-file-directory를 이 경로로 바꾼다. */
        private val PG_DIRECTORY: Path = Files.createTempDirectory("payrecon-pg-settlement-")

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
            registry.add("spring.kafka.bootstrap-servers") { System.getProperty("spring.embedded.kafka.brokers") }
            registry.add("payrecon.recon.pg-file-directory") { PG_DIRECTORY.toString() }
        }

        @JvmStatic
        @AfterAll
        fun deletePgSettlementFile() {
            PG_DIRECTORY.toFile().deleteRecursively()
        }
    }
}
