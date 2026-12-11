package com.payrecon.settlement.application

import com.payrecon.settlement.application.config.DltProperties
import com.payrecon.settlement.application.config.SettlementProperties
import com.payrecon.settlement.infrastructure.messaging.DltHeaders
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.header.internals.RecordHeaders
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service
import java.nio.charset.StandardCharsets
import java.time.Clock
import java.time.Duration
import java.util.Properties
import java.util.concurrent.TimeUnit

/** DLT 재처리 결과. 몇 건을 다시 내보냈고, 왜 실패했는지 그대로 돌려준다. */
data class ReplayReport(
    val replayed: Int,
    val failed: Int,
    val failures: List<String>,
    val note: String? = null,
)

/**
 * DLT에 쌓인 레코드를 원본 토픽으로 다시 보낸다.
 *
 * - payload와 키는 그대로 두고, 헤더에 `x-replay-count`(증가), `x-replayed-from-dlt`, `x-replay-at`을 붙인다.
 *   이전 실패의 흔적인 `kafka_dlt-*`, `x-failure-*` 헤더는 새 판단을 흐리지 않도록 걷어낸다.
 * - 진행 지점은 전용 컨슈머 그룹(`payrecon.dlt.replay-group`)에 남긴다. 같은 레코드를 두 번 내보내지 않는다.
 * - 재발행이 성공한 레코드만 offset을 커밋한다. 실패하면 그 자리에서 멈추고 사유를 돌려준다.
 * - 재처리된 이벤트가 또 실패하면 [com.payrecon.settlement.infrastructure.messaging.KafkaReliabilityConfig]가
 *   재처리 횟수를 보고 quarantine 토픽으로 보낸다. 그 순간 루프가 끝난다.
 */
@Service
class DltReplayService(
    private val consumerFactory: ConsumerFactory<String, String>,
    private val kafkaTemplate: KafkaTemplate<String, String>,
    private val settlementProperties: SettlementProperties,
    private val dltProperties: DltProperties,
    private val clock: Clock,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    fun replay(limit: Int): ReplayReport {
        val max = limit.coerceIn(1, dltProperties.replayLimit)
        val report = try {
            openConsumer().use { consumer -> replayRecords(consumer, max) }
        } catch (ex: KafkaException) {
            log.warn("DLT 재처리를 시작하지 못했다. topic={}", dltProperties.topic, ex)
            ReplayReport(replayed = 0, failed = 0, failures = emptyList(), note = "DLT를 읽을 수 없다: ${ex.message}")
        }
        log.info("DLT 재처리 결과 replayed={} failed={}", report.replayed, report.failed)
        return report
    }

    private fun openConsumer(): Consumer<String, String> {
        val overrides = Properties()
        overrides[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] = "false"
        overrides[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = "earliest"
        // DLT가 아직 없을 때 재처리 요청이 토픽을 새로 만들지 않게 한다.
        overrides[ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG] = "false"
        return consumerFactory.createConsumer(dltProperties.replayGroup, "dlt-replay", null, overrides)
    }

    private fun replayRecords(consumer: Consumer<String, String>, limit: Int): ReplayReport {
        val partitions = consumer.partitionsFor(dltProperties.topic, PARTITION_LOOKUP_TIMEOUT)
            ?.map { TopicPartition(dltProperties.topic, it.partition()) }
            .orEmpty()
        if (partitions.isEmpty()) {
            return ReplayReport(replayed = 0, failed = 0, failures = emptyList(), note = "DLT 토픽이 없다")
        }
        // 그룹 조인(리밸런스)을 기다리지 않고, 저장된 진행 지점에서 바로 읽는다.
        consumer.assign(partitions)
        partitions.forEach { partition -> seekToProgress(consumer, partition) }

        val failures = mutableListOf<String>()
        var replayed = 0
        var idlePolls = 0
        while (idlePolls < MAX_IDLE_POLLS && replayed < limit && failures.isEmpty()) {
            val records = consumer.poll(POLL_TIMEOUT)
            idlePolls = if (records.isEmpty()) idlePolls + 1 else 0
            for (record in records) {
                if (replayed >= limit || failures.isNotEmpty()) {
                    break
                }
                val failure = republish(consumer, record)
                if (failure == null) {
                    replayed += 1
                } else {
                    failures += failure
                }
            }
        }
        return ReplayReport(replayed = replayed, failed = failures.size, failures = failures)
    }

    private fun seekToProgress(consumer: Consumer<String, String>, partition: TopicPartition) {
        val committed = consumer.committed(partition)
        if (committed == null) {
            consumer.seekToBeginning(listOf(partition))
        } else {
            consumer.seek(partition, committed.offset())
        }
    }

    /** 한 레코드를 원본 토픽으로 다시 보낸다. 성공하면 null, 실패하면 사유를 돌려준다. */
    private fun republish(consumer: Consumer<String, String>, record: ConsumerRecord<String, String>): String? =
        try {
            // 파티션을 비워 두면 프로듀서가 고른다(DeadLetterPublishingRecoverer와 같은 방식).
            val outbound: ProducerRecord<String, String> = ProducerRecord(
                settlementProperties.topic,
                null,
                record.key(),
                record.value(),
                replayHeaders(record),
            )
            kafkaTemplate.send(outbound).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            commit(consumer, record)
            log.info(
                "DLT 재처리 발행 offset={} partition={} replayCount={}",
                record.offset(),
                record.partition(),
                DltHeaders.replayCount(record.headers()) + 1,
            )
            null
        } catch (ex: Exception) {
            // 여기서 멈춘다. 커밋하지 않은 레코드는 다음 재처리 요청에서 다시 읽힌다.
            log.error("DLT 재처리 발행 실패 offset={} partition={}", record.offset(), record.partition(), ex)
            "partition=${record.partition()} offset=${record.offset()} 재발행 실패: ${ex.message}"
        }

    private fun commit(consumer: Consumer<String, String>, record: ConsumerRecord<String, String>) {
        val offsets = mapOf(
            TopicPartition(record.topic(), record.partition()) to OffsetAndMetadata(record.offset() + 1),
        )
        consumer.commitSync(offsets)
    }

    private fun replayHeaders(record: ConsumerRecord<String, String>): Headers {
        val headers = RecordHeaders()
        record.headers().forEach { header ->
            if (STRIPPED_HEADER_PREFIXES.none { header.key().startsWith(it) }) {
                headers.add(header)
            }
        }
        headers.add(DltHeaders.REPLAY_COUNT, (DltHeaders.replayCount(record.headers()) + 1).toString().toByteArray(UTF_8))
        headers.add(DltHeaders.REPLAYED_FROM_DLT, "true".toByteArray(UTF_8))
        headers.add(DltHeaders.REPLAY_AT, clock.instant().toString().toByteArray(UTF_8))
        return headers
    }

    companion object {
        private val UTF_8 = StandardCharsets.UTF_8
        private val POLL_TIMEOUT: Duration = Duration.ofMillis(300)
        private val PARTITION_LOOKUP_TIMEOUT: Duration = Duration.ofSeconds(3)
        private const val MAX_IDLE_POLLS = 2
        private const val SEND_TIMEOUT_SECONDS = 10L

        /** 이전 실패와 재처리의 흔적. 새 시도의 헤더와 섞이지 않게 걷어낸다. */
        private val STRIPPED_HEADER_PREFIXES = listOf("kafka_dlt-", "x-replay-", "x-failure-")
    }
}
