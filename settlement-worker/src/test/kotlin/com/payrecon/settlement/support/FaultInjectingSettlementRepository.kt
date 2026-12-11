package com.payrecon.settlement.support

import com.payrecon.settlement.application.port.SettlementRepository
import com.payrecon.settlement.domain.Settlement
import org.springframework.dao.DataAccessResourceFailureException
import java.time.LocalDate
import java.util.concurrent.ConcurrentHashMap

/**
 * 통합 테스트용 정산 저장소 데코레이터. 운영 코드는 건드리지 않고 실패 상황만 주입한다.
 *
 * - **경합 재현**: `hideSettlement`는 `find`가 정해진 횟수만큼 "행 없음"을 돌려주게 한다.
 *   이미 커밋된 정산 행이 있어도 서비스는 새 행을 insert하려 하고, DB의 `uk_settlement_seller_date`가 막는다.
 *   스레드를 세우지 않아도 D2(정산 유니크 위반)가 결정적으로 난다.
 * - **일시 장애**: `failNext`는 지정한 셀러의 `find`에서 정해진 횟수만큼 DB 장애를 흉내 낸다.
 *   재시도를 소진시키면 DLT 경로를 볼 수 있다.
 */
class FaultInjectingSettlementRepository(
    private val delegate: SettlementRepository,
) : SettlementRepository {
    private val failures = ConcurrentHashMap<Long, Int>()
    private val hidden = ConcurrentHashMap<Long, Int>()

    /** 지정한 셀러의 다음 `find`부터 [times]번 장애를 던진다. */
    fun failNext(sellerId: Long, times: Int) {
        failures[sellerId] = times
    }

    /** 지정한 셀러의 다음 `find` [times]번이 "행 없음"을 돌려준다. */
    fun hideSettlement(sellerId: Long, times: Int) {
        hidden[sellerId] = times
    }

    fun clearFailures() {
        failures.clear()
        hidden.clear()
    }

    override fun find(sellerId: Long, settlementDate: LocalDate, currency: String): Settlement? {
        val remainingFailures = failures[sellerId] ?: 0
        if (remainingFailures > 0) {
            failures[sellerId] = remainingFailures - 1
            throw DataAccessResourceFailureException("테스트 주입: 셀러 $sellerId 일시 장애")
        }
        val remainingHidden = hidden[sellerId] ?: 0
        if (remainingHidden > 0) {
            hidden[sellerId] = remainingHidden - 1
            return null
        }
        return delegate.find(sellerId, settlementDate, currency)
    }

    override fun save(settlement: Settlement): Settlement = delegate.save(settlement)
}
