package com.payrecon.settlement.infrastructure.file

import com.payrecon.settlement.application.config.ReconProperties
import com.payrecon.settlement.application.port.PgSettlementReader
import com.payrecon.settlement.domain.PgSettlementFile
import com.payrecon.settlement.domain.PgSettlementRow
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.LocalDate
import java.time.format.DateTimeFormatter

class PgSettlementFileNotFoundException(val path: String) :
    IllegalStateException("PG 정산 파일이 없다: $path")

/**
 * PG 정산 CSV 어댑터.
 *
 * 파일 형식(고정): pg_settlement_yyyyMMdd.csv, UTF-8, 헤더 1줄
 *   order_no,amount,fee,currency,paid_at
 *   ORD-20261210-1A2B3C4D,19800,653,KRW,2026-12-10T12:00:00Z
 * 금액은 원 단위 정수다. 형식이 어긋난 행은 조용히 건너뛰지 않고 줄 번호와 함께 실패시킨다.
 * 대사에서 "못 읽은 행"은 곧 "없는 주문"으로 오판되기 때문이다.
 */
@Component
class CsvPgSettlementReader(
    private val properties: ReconProperties,
) : PgSettlementReader {
    private val log = LoggerFactory.getLogger(javaClass)

    override fun read(reconDate: LocalDate): PgSettlementFile {
        val fileName = "pg_settlement_${reconDate.format(DateTimeFormatter.BASIC_ISO_DATE)}.csv"
        val path = Path.of(properties.pgFileDirectory, fileName)
        if (!Files.exists(path)) {
            throw PgSettlementFileNotFoundException(path.toString())
        }

        val rows = mutableListOf<PgSettlementRow>()
        Files.newBufferedReader(path, StandardCharsets.UTF_8).use { reader ->
            reader.lineSequence().forEachIndexed { index, raw ->
                val line = raw.trim()
                if (line.isEmpty() || line.startsWith("#") || index == 0) {
                    return@forEachIndexed
                }
                rows += parse(index + 1, line)
            }
        }
        log.info("PG 정산 파일 읽음 file={} rows={}", fileName, rows.size)
        return PgSettlementFile(fileName = fileName, reconDate = reconDate, rows = rows)
    }

    private fun parse(lineNumber: Int, line: String): PgSettlementRow {
        val columns = line.split(",").map { it.trim() }
        if (columns.size != 5) {
            error("PG CSV ${lineNumber}번째 줄의 컬럼 수가 5가 아니다: $line")
        }
        val amount = columns[1].toLongOrNull()
            ?: error("PG CSV ${lineNumber}번째 줄 금액이 숫자가 아니다: ${columns[1]}")
        val fee = columns[2].toLongOrNull()
            ?: error("PG CSV ${lineNumber}번째 줄 수수료가 숫자가 아니다: ${columns[2]}")
        val paidAt = runCatching { Instant.parse(columns[4]) }.getOrElse {
            error("PG CSV ${lineNumber}번째 줄 paid_at이 ISO-8601이 아니다: ${columns[4]}")
        }
        return PgSettlementRow(
            orderNo = columns[0],
            amount = amount,
            fee = fee,
            currency = columns[3],
            paidAt = paidAt,
        )
    }
}
