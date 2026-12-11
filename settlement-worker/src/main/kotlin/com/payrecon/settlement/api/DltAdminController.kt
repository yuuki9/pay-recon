package com.payrecon.settlement.api

import com.payrecon.settlement.application.DltReplayService
import com.payrecon.settlement.application.ReplayReport
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController

/**
 * DLT 재처리 실행. 재시도를 소진해 DLT에 쌓인 레코드를 원본 토픽으로 다시 보낸다.
 *
 * `limit`은 이번 호출에서 최대 몇 건을 내보낼지다(기본 100). 같은 DLT 레코드는 전용 컨슈머 그룹의
 * 진행 지점 덕분에 두 번 나가지 않는다. 실패하면 그 건의 파티션·오프셋과 사유를 돌려주고 멈춘다.
 *
 * 주의: 대사 수동 실행 엔드포인트와 마찬가지로 인증이 없다. 운영에 올릴 때는 관리자 인증과
 * 감사 로그(누가 언제 몇 건을 재처리했는지)를 반드시 붙여야 한다. 로드맵 2주차 항목.
 */
@RestController
@RequestMapping("/admin/dlt")
class DltAdminController(
    private val replayService: DltReplayService,
) {
    @PostMapping("/replay")
    fun replay(@RequestParam(defaultValue = "100") limit: Int): ReplayReport = replayService.replay(limit)
}
