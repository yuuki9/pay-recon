package com.payrecon.settlement.application.port

import com.payrecon.settlement.domain.PgSettlementFile
import java.time.LocalDate

/**
 * PG 정산 파일 읽기. 지금은 로컬 CSV 어댑터 하나이고,
 * 나중에 PG별 API/SFTP 다운로드 어댑터를 붙여도 이 포트는 그대로 둔다.
 */
interface PgSettlementReader {
    fun read(reconDate: LocalDate): PgSettlementFile
}
