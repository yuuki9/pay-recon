package com.payrecon.settlement.support

import com.payrecon.settlement.application.port.SettlementRepository
import com.payrecon.settlement.domain.Settlement
import org.springframework.dao.DataAccessResourceFailureException
import java.time.LocalDate
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.TimeUnit

/**
 * 통합 테스트용 정산 저장소 데코레이터. 운영 코드는 건드리지 않고 두 가지 상황만 주입한다.
 *
 * - **동시 경합**: 같은 셀러의 `find` 두 건이 모두 "행 없음"을 읽은 뒤에야 진행하게 만든다.
 *   두 트랜잭션이 동시에 insert를 시도하므로 정산 유니크 제약(`uk_settlement_seller_date`) 위반이 결정적으로 난다(D2 재현).
 * - **일시 장애**: 지정한 셀러의 `find`에서 정해진 횟수만큼 DB 장애를 흉내 낸다. 재시도를 소진시키면 DLT 경로를 볼 수 있다.
 */
class FaultInjectingSettlementRepository(
    private val delegate: SettlementRepository,
) : SettlementRepository {
    private val failures = ConcurrentHashMap<Long, Int>()
    private val lock = Any()
    private var barrierUses = 0
    private val barrier = CyclicBarrier(BARRIER_PARTIES)

    /** 지정한 셀러의 다음 `find`부터 [times]번 장애를 던진다. */
    fun failNext(sellerId: Long, times: Int) {
        failures[sellerId] = times
    }

    fun clearFailures() {
        failures.clear()
    }

    /** 다음 [uses]번의 `find`를 장벽에 세운다. 두 소비자 스레드가 동시에 insert하는 상황을 만든다. */
    fun armBarrier(uses: Int) {
        synchronized(lock) { barrierUses = uses }
    }

    override fun find(sellerId: Long, settlementDate: LocalDate, currency: String): Settlement? {
        // 먼저 읽고 나서 장벽에 선다. 두 스레드가 모두 "행 없음"을 읽은 것이 보장된다.
        val found = delegate.find(sellerId, settlementDate, currency)
        awaitBarrier()
        val remaining = failures[sellerId] ?: 0
        if (remaining > 0) {
            failures[sellerId] = remaining - 1
            throw DataAccessResourceFailureException("테스트 주입: 셀러 $sellerId 일시 장애")
        }
        return found
    }

    override fun save(settlement: Settlement): Settlement = delegate.save(settlement)

    private fun awaitBarrier() {
        val armed = synchronized(lock) {
            if (barrierUses > 0) {
                barrierUses -= 1
                true
            } else {
                false
            }
        }
        if (armed) {
            barrier.await(BARRIER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        }
    }

    companion object {
        private const val BARRIER_PARTIES = 2
        private const val BARRIER_TIMEOUT_SECONDS = 20L
    }
}
