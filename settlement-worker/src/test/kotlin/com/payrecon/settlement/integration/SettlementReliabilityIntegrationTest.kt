package com.payrecon.settlement.integration

import com.fasterxml.jackson.databind.ObjectMapper
import com.payrecon.settlement.application.DltReplayService
import com.payrecon.settlement.application.SettlementService
import com.payrecon.settlement.domain.event.OrderPlaced
import com.payrecon.settlement.infrastructure.messaging.DltHeaders
import com.payrecon.settlement.infrastructure.messaging.OrderPlacedListener
import com.payrecon.settlement.infrastructure.persistence.LedgerEntryJpaRepository
import com.payrecon.settlement.infrastructure.persistence.ProcessedEventJpaRepository
import com.payrecon.settlement.infrastructure.persistence.SettlementJpaRepository
import com.payrecon.settlement.infrastructure.persistence.SettlementRepositoryAdapter
import com.payrecon.settlement.support.DltPublishGate
import com.payrecon.settlement.support.FaultInjectingSettlementRepository
import com.payrecon.settlement.support.GatedKafkaOperations
import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.MethodOrderer
import org.junit.jupiter.api.Order
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestMethodOrder
import org.junit.jupiter.api.Timeout
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.context.annotation.Primary
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.core.KafkaOperations
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.test.context.EmbeddedKafka
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.util.Properties
import java.util.UUID
import java.util.concurrent.TimeUnit

/**
 * D2(이벤트 유실)·D3(재시도) 수정의 실행 증거. 실제 Postgres와 실제 Kafka 브로커에서 돈다.
 *
 * 확인하는 것:
 * 1. 정산 유니크 제약(`uk_settlement_seller_date`) 위반이 나도 이벤트가 유실되지 않고 재시도로 반영된다
 *    (processed_event = 주문 수, 정산 집계·원장도 함께).
 * 2. 재시도를 소진한 레코드는 DLT로 가고, **DLT 발행이 성공하기 전에는 원본 offset이 커밋되지 않는다.**
 * 3. DLT 재처리로 원본 토픽에 다시 보내면 정상 처리되고 멱등키가 채워진다.
 * 4. 재처리된 이벤트가 또 실패하면 quarantine으로 가고 루프가 끝난다.
 *
 * 테스트 순서에 의존한다(DLT에 쌓인 레코드를 이어받아 재처리한다). 각 테스트는 @Timeout으로 상한을 두어,
 * 실패가 빌드를 붙잡고 늘어지지 않게 한다.
 */
@SpringBootTest(
    properties = [
        // 스케줄러가 테스트 중에 끼어들지 않게 한다.
        "payrecon.recon.cron=0 0 0 1 1 *",
        "payrecon.retention.cron=0 0 0 1 1 *",
        // 재시도는 짧게. 횟수 상한은 운영 기본값과 같은 의미를 유지한다.
        "payrecon.retry.transient.initial-ms=20",
        "payrecon.retry.transient.max-ms=80",
        "payrecon.retry.transient.max-retries=2",
        "payrecon.retry.contention.initial-ms=10",
        "payrecon.retry.contention.max-ms=40",
        "payrecon.retry.contention.max-retries=3",
        "payrecon.dlt.max-replay-attempts=2",
    ],
)
@Testcontainers(disabledWithoutDocker = true)
@EmbeddedKafka(
    partitions = 3,
    topics = ["order.placed.v1", "order.placed.v1.DLT", "order.placed.v1.QUARANTINE"],
)
@Import(SettlementReliabilityIntegrationTest.TestBeans::class)
@TestMethodOrder(MethodOrderer.OrderAnnotation::class)
class SettlementReliabilityIntegrationTest {
    @Autowired
    private lateinit var kafkaTemplate: KafkaTemplate<String, String>

    @Autowired
    private lateinit var consumerFactory: ConsumerFactory<String, String>

    @Autowired
    private lateinit var objectMapper: ObjectMapper

    @Autowired
    private lateinit var replayService: DltReplayService

    @Autowired
    private lateinit var meterRegistry: MeterRegistry

    @Autowired
    private lateinit var processedEvents: ProcessedEventJpaRepository

    @Autowired
    private lateinit var settlements: SettlementJpaRepository

    @Autowired
    private lateinit var ledgerEntries: LedgerEntryJpaRepository

    @Autowired
    private lateinit var faults: FaultInjectingSettlementRepository

    @Autowired
    private lateinit var gate: DltPublishGate

    @Value("\${spring.kafka.bootstrap-servers}")
    private lateinit var bootstrapServers: String

    @AfterEach
    fun openGate() {
        // 실패한 테스트가 게이트를 닫아 둔 채 끝나도 다음 테스트의 DLT 발행이 막히지 않게 한다.
        gate.open()
    }

    @Test
    @Timeout(TEST_TIMEOUT_SECONDS)
    @Order(1)
    fun `정산 유니크 위반이 나도 이벤트를 잃지 않고 재시도로 모두 반영한다`() {
        val sellerId = 9101L
        val first = order(sellerId, "ORD-CONTENTION-1", "2026-12-01T05:00:00Z")
        publish(first, partition = 0)
        awaitMarked(first)

        // 이미 커밋된 정산 행이 있는데도 find가 "행 없음"을 돌려주게 만든다.
        // 서비스는 새 행을 insert하려 하고, uk_settlement_seller_date와 부딪힌다(D2 재현).
        faults.hideSettlement(sellerId, times = 1)
        val second = order(sellerId, "ORD-CONTENTION-2", "2026-12-01T05:00:00Z")
        publish(second, partition = 1)
        awaitMarked(second)

        // 유니크 위반은 실제로 났고(경합 카운터), 진 쪽은 롤백 후 재시도로 반영됐다. 이벤트는 1건도 잃지 않았다.
        assertThat(contentionFailures()).describedAs("경합 분류 카운터").isGreaterThanOrEqualTo(1.0)
        val settlement = settlements.findBySellerIdAndSettlementDateAndCurrency(sellerId, SETTLEMENT_DATE_1, CURRENCY)
        assertThat(settlement).isNotNull()
        assertThat(settlement!!.orderCount).isEqualTo(2)
        assertThat(settlement.grossAmount).isEqualTo(39_600L)
        assertThat(ledgerEntries.findBySettlementDate(SETTLEMENT_DATE_1).filter { it.sellerId == sellerId }).hasSize(4)
    }

    @Test
    @Timeout(TEST_TIMEOUT_SECONDS)
    @Order(2)
    fun `재시도를 소진한 이벤트는 DLT로 가고 원본 offset은 DLT 발행 뒤에만 커밋된다`() {
        val payload = "{\"eventId\":"

        // DLT 발행을 실패시켜 둔다. 복구가 실패하는 동안 컨테이너는 offset을 커밋하지 않아야 한다.
        gate.failUntilOpened()
        val sent = sendRaw(payload, "ORD-POISON-1", partition = 2)
        assertThat(gate.awaitAttempt(DLT_ATTEMPT_WAIT_MILLIS))
            .describedAs("DLT 발행 시도가 있어야 한다")
            .isTrue()

        assertThat(readTopic(DLT_TOPIC)).describedAs("발행 실패 중에는 DLT가 비어 있어야 한다").isEmpty()
        assertThat(committedOffset(OrderPlaced.TOPIC, 2))
            .describedAs("DLT 발행 전에는 원본 offset이 커밋되지 않아야 한다")
            .isLessThanOrEqualTo(sent.offset())

        gate.open()
        await().atMost(AWAIT_TIMEOUT).pollInterval(POLL_INTERVAL).untilAsserted {
            assertThat(readTopic(DLT_TOPIC).map { it.value() }).contains(payload)
        }
        await().atMost(AWAIT_TIMEOUT).pollInterval(POLL_INTERVAL).untilAsserted {
            assertThat(committedOffset(OrderPlaced.TOPIC, 2)).isGreaterThanOrEqualTo(sent.offset() + 1)
        }

        val dltRecord = readTopic(DLT_TOPIC).single { it.value() == payload }
        assertThat(header(dltRecord, "kafka_dlt-original-topic")).isEqualTo(OrderPlaced.TOPIC)
        assertThat(intHeader(dltRecord, "kafka_dlt-original-partition")).isEqualTo(2)
        assertThat(longHeader(dltRecord, "kafka_dlt-original-offset")).isEqualTo(sent.offset())
        assertThat(header(dltRecord, "kafka_dlt-original-consumer-group")).isEqualTo(SettlementService.CONSUMER_GROUP)
        assertThat(header(dltRecord, "kafka_dlt-exception-message").orEmpty()).contains("역직렬화 실패")
        assertThat(header(dltRecord, DltHeaders.FAILURE_CLASSIFICATION)).isEqualTo("PERMANENT")
        assertThat(header(dltRecord, DltHeaders.FAILURE_AT).orEmpty()).isNotBlank()
        assertThat(header(dltRecord, DltHeaders.FAILURE_REASON).orEmpty()).isNotBlank()
    }

    @Test
    @Timeout(TEST_TIMEOUT_SECONDS)
    @Order(3)
    fun `DLT 재처리로 원본 토픽에 다시 보내면 정상 처리되고 멱등키가 채워진다`() {
        val sellerId = 9201L
        val event = order(sellerId, "ORD-REPLAY-1", "2026-12-02T05:00:00Z")

        // 일시 장애를 계속 주입해 재시도를 소진시키고 DLT로 보낸다.
        faults.failNext(sellerId, times = 100)
        publish(event, partition = 0)
        await().atMost(AWAIT_TIMEOUT).pollInterval(POLL_INTERVAL).untilAsserted {
            assertThat(readTopic(DLT_TOPIC).map { it.value() }).contains(payloadOf(event))
        }

        // 장애가 사라진 뒤 재처리하면 원본 토픽으로 다시 나가 정상 처리된다.
        faults.clearFailures()
        val report = replayService.replay(50)
        assertThat(report.failed).describedAs("재발행 실패 목록: " + report.failures).isZero()
        assertThat(report.replayed).isGreaterThanOrEqualTo(1)

        await().atMost(AWAIT_TIMEOUT).pollInterval(POLL_INTERVAL).untilAsserted {
            assertThat(processedEvents.findAll().map { it.eventId }).contains(event.eventId)
        }
        val settlement = settlements.findBySellerIdAndSettlementDateAndCurrency(sellerId, SETTLEMENT_DATE_2, CURRENCY)
        assertThat(settlement).isNotNull()
        assertThat(settlement!!.orderCount).isEqualTo(1)
        assertThat(ledgerEntries.findBySettlementDate(SETTLEMENT_DATE_2).filter { it.sellerId == sellerId }).hasSize(2)
    }

    @Test
    @Timeout(TEST_TIMEOUT_SECONDS)
    @Order(4)
    fun `재처리된 이벤트가 또 실패하면 quarantine으로 보내고 루프를 끝낸다`() {
        val payload = "{\"orderNo\":\"ORD-QUARANTINE-1\"}"
        sendRaw(payload, "ORD-QUARANTINE-1", partition = 1)
        await().atMost(AWAIT_TIMEOUT).pollInterval(POLL_INTERVAL).untilAsserted {
            assertThat(readTopic(DLT_TOPIC).map { it.value() }).contains(payload)
        }

        // 1차 재처리: 다시 실패해 재처리 횟수 1로 DLT에 다시 쌓인다.
        replayService.replay(50)
        await().atMost(AWAIT_TIMEOUT).pollInterval(POLL_INTERVAL).untilAsserted {
            assertThat(replayCounts(payload)).contains(1)
        }

        // 2차 재처리: 재처리 횟수가 상한(2)에 닿아 원본 토픽이 아니라 quarantine으로 간다.
        replayService.replay(50)
        await().atMost(AWAIT_TIMEOUT).pollInterval(POLL_INTERVAL).untilAsserted {
            assertThat(readTopic(QUARANTINE_TOPIC).map { it.value() }).contains(payload)
        }

        // quarantine으로 간 레코드는 DLT에 남지 않으므로 다음 재처리에서 다시 순환하지 않는다.
        val dltCopies = readTopic(DLT_TOPIC).count { it.value() == payload }
        replayService.replay(50)
        assertThat(readTopic(DLT_TOPIC).count { it.value() == payload }).isEqualTo(dltCopies)
        assertThat(readTopic(QUARANTINE_TOPIC).count { it.value() == payload }).isEqualTo(1)
    }

    private fun awaitMarked(event: OrderPlaced) {
        await().atMost(AWAIT_TIMEOUT).pollInterval(POLL_INTERVAL).untilAsserted {
            assertThat(processedEvents.findAll().map { it.eventId }).contains(event.eventId)
        }
    }

    private fun order(sellerId: Long, orderNo: String, placedAt: String) = OrderPlaced(
        eventId = UUID.randomUUID(),
        orderNo = orderNo,
        sellerId = sellerId,
        customerId = 42L,
        currency = CURRENCY,
        totalAmount = 19_800L,
        itemCount = 2,
        placedAt = Instant.parse(placedAt),
    )

    private fun payloadOf(event: OrderPlaced): String = objectMapper.writeValueAsString(event)

    private fun publish(event: OrderPlaced, partition: Int? = null): RecordMetadata =
        sendRaw(payloadOf(event), event.orderNo, partition)

    private fun sendRaw(payload: String, key: String, partition: Int? = null): RecordMetadata {
        val future = if (partition == null) {
            kafkaTemplate.send(OrderPlaced.TOPIC, key, payload)
        } else {
            kafkaTemplate.send(OrderPlaced.TOPIC, partition, key, payload)
        }
        return future.get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS).recordMetadata
    }

    /** 토픽 전체를 처음부터 읽어 모은다. 읽기 전용 컨슈머를 매번 새 그룹으로 띄운다. */
    private fun readTopic(topic: String): List<ConsumerRecord<String, String>> {
        val overrides = Properties()
        overrides[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] = "false"
        overrides[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = "earliest"
        overrides[ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG] = "false"
        val group = "reliability-reader-${UUID.randomUUID()}"
        return consumerFactory.createConsumer(group, "reliability-reader", null, overrides).use { consumer ->
            val partitions = consumer.partitionsFor(topic, PARTITION_LOOKUP_TIMEOUT)
                ?.map { TopicPartition(topic, it.partition()) }
                .orEmpty()
            if (partitions.isEmpty()) {
                return@use emptyList()
            }
            consumer.assign(partitions)
            consumer.seekToBeginning(partitions)
            drain(consumer)
        }
    }

    private fun drain(consumer: Consumer<String, String>): List<ConsumerRecord<String, String>> {
        val collected = mutableListOf<ConsumerRecord<String, String>>()
        var idlePolls = 0
        while (idlePolls < MAX_IDLE_POLLS) {
            val records = consumer.poll(POLL_TIMEOUT)
            if (records.isEmpty()) {
                idlePolls += 1
            } else {
                idlePolls = 0
                collected.addAll(records.toList())
            }
        }
        return collected
    }

    /** DLT에 쌓인 해당 payload의 재처리 횟수(x-replay-count) 목록. */
    private fun replayCounts(payload: String): List<Int> =
        readTopic(DLT_TOPIC).filter { it.value() == payload }.map { DltHeaders.replayCount(it.headers()) }

    private fun committedOffset(topic: String, partition: Int): Long {
        AdminClient.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers)).use { admin ->
            val offsets = admin.listConsumerGroupOffsets(SettlementService.CONSUMER_GROUP)
                .partitionsToOffsetAndMetadata()
                .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            return offsets[TopicPartition(topic, partition)]?.offset() ?: -1L
        }
    }

    private fun contentionFailures(): Double =
        meterRegistry.find(OrderPlacedListener.FAILURE_METRIC).tag("classification", "contention").counter()?.count() ?: 0.0

    private fun header(record: ConsumerRecord<String, String>, name: String): String? =
        record.headers().lastHeader(name)?.let { String(it.value(), StandardCharsets.UTF_8) }

    private fun intHeader(record: ConsumerRecord<String, String>, name: String): Int? =
        record.headers().lastHeader(name)?.let { ByteBuffer.wrap(it.value()).int }

    private fun longHeader(record: ConsumerRecord<String, String>, name: String): Long? =
        record.headers().lastHeader(name)?.let { ByteBuffer.wrap(it.value()).long }

    companion object {
        const val DLT_TOPIC = "order.placed.v1.DLT"
        const val QUARANTINE_TOPIC = "order.placed.v1.QUARANTINE"

        private const val CURRENCY = "KRW"
        private const val TEST_TIMEOUT_SECONDS = 360L
        private const val DLT_ATTEMPT_WAIT_MILLIS = 30_000L
        private val SETTLEMENT_DATE_1: LocalDate = LocalDate.of(2026, 12, 1)
        private val SETTLEMENT_DATE_2: LocalDate = LocalDate.of(2026, 12, 2)
        private val AWAIT_TIMEOUT: Duration = Duration.ofSeconds(45)
        private val POLL_INTERVAL: Duration = Duration.ofMillis(200)
        private val POLL_TIMEOUT: Duration = Duration.ofMillis(1000)
        private val PARTITION_LOOKUP_TIMEOUT: Duration = Duration.ofSeconds(5)
        private const val MAX_IDLE_POLLS = 3
        private const val SEND_TIMEOUT_SECONDS = 10L
        private const val ADMIN_TIMEOUT_SECONDS = 10L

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
        }
    }

    @TestConfiguration
    class TestBeans {
        @Bean
        @Primary
        fun faultInjectingSettlementRepository(
            delegate: SettlementRepositoryAdapter,
        ): FaultInjectingSettlementRepository = FaultInjectingSettlementRepository(delegate)

        @Bean
        fun dltPublishGate(): DltPublishGate = DltPublishGate()

        @Bean
        @Primary
        fun gatedKafkaOperations(
            template: KafkaTemplate<Any, Any>,
            gate: DltPublishGate,
        ): KafkaOperations<Any, Any> = GatedKafkaOperations(template, gate)
    }
}
