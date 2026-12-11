# 3주 로드맵

전제: 하루 2~3시간, 주 5일. 각 주차는 "돌아가는 것"으로 끝나고, 완료 기준(DoD)은 체크박스로 확인한다.
1주차가 끝나면 happy path가 끝까지 흐르고, 3주차가 끝나면 README의 숫자가 "측정 예정"에서 "측정값"으로 바뀐다.

---

## 1주차: happy path + 아웃박스 + 중복 소비

목표: 주문 한 건이 정산 원장까지 도달하고, 같은 이벤트를 두 번 보내도 금액이 바뀌지 않는다.

### 작업

- [x] `gradle wrapper --gradle-version 8.10` 실행, 첫 빌드 통과 (`./gradlew build`)
- [x] Flyway 마이그레이션과 엔티티 매핑 검증 (`ddl-auto: validate` 통과) — CI 통합 테스트의 Postgres 컨테이너에서 확인
- [ ] `docker compose up -d postgres kafka` 후 두 앱 기동
- [ ] `POST /orders` → `orders` 1행, `outbox_event` 1행(PENDING) 확인
- [ ] 아웃박스 폴러가 Kafka로 발행, `PUBLISHED` 전환 확인
- [ ] 컨슈머가 `settlement` 1행, `ledger_entry` 2행(SALE/FEE) 생성 확인
- [ ] 같은 `OrderPlaced`를 수동으로 두 번 발행해 중복 소비 방어 확인
- [x] `OrderServiceTest`, `OutboxPublisherTest`, `SettlementServiceTest` 통과
- [x] Testcontainers 통합 테스트를 `@Disabled` 대신 `disabledWithoutDocker`로 바꾸고 CI(도커)에서 실행 — 2개 PASSED

### 완료 기준 (DoD)

- [x] `./gradlew build test`가 로컬에서 통과한다
- [ ] 주문 1건이 5초 안에 `ledger_entry`까지 도달한다(수동 확인)
- [ ] 같은 이벤트 2회 소비 후 `gross_amount`가 변하지 않는다
- [ ] 아웃박스 발행에 실패해도(`docker compose stop kafka`) 앱이 죽지 않고, Kafka 재기동 후 발행이 재개된다
- [ ] README 6절의 실행 절차만 보고 처음 온 사람이 같은 결과를 재현할 수 있다

---

## 2주차: 실패 시나리오 + 대사 배치 + 불일치 알림

목표: 틀어졌을 때 틀어진 사실이 리포트로 남고, 사람이 볼 대상이 구분된다.

### 작업

- [ ] 대사 배치를 실제 날짜로 돌려 `recon_report`/`recon_discrepancy` 생성 확인
- [ ] `sample-data`의 5가지 상황(일치/금액차/원장누락 소액·고액/PG중복)이 의도대로 분류되는지 확인
- [ ] 대사 재실행(`force=true`) 시 보정 엔트리가 늘지 않는지 확인
- [ ] poison message(깨진 JSON) 처리: 로그 + ack, DLT 연결
- [ ] `DEAD` 아웃박스 이벤트 조회·재발행 도구(관리자 엔드포인트 또는 CLI)
- [ ] 불일치 알림: 수동 확인 건수를 Slack webhook 또는 메일로 발송 (메트릭 카운터는 이미 있음)
- [ ] `recon_discrepancy.resolution` 변경 API(`MANUAL_REVIEW → RESOLVED`)와 처리 메모
- [ ] `/admin/recon`에 관리자 인증 추가
- [ ] `docs/runbook.md` 작성: 대사 실패, 불일치 폭증, 아웃박스 적체 시 대응 절차

### 완료 기준 (DoD)

- [ ] 대사 리포트 1건에 `matched_count + mismatch_count`가 PG 파일 행 수와 맞는다(중복 행 제외 규칙 포함)
- [ ] 5가지 불일치 유형이 각각 기대한 `resolution`으로 저장된다
- [ ] 금액 불일치가 자동 보정되지 않는다(테스트로 고정)
- [ ] 알림이 실제로 도착한다(스크린샷 또는 로그로 확인)
- [ ] `MANUAL_REVIEW` 건을 `RESOLVED`로 바꾸고, 누가 언제 바꿨는지 남는다

---

## 3주차: 부하·관측·문서·면접

목표: 숫자로 말할 수 있게 만들고, 그 숫자를 설명할 수 있게 정리한다.

### 작업

- [ ] k6 부하 테스트 실행: `make load` (단계별 VU 램프)
- [ ] 결과 기록: p99, TPS, 실패율, 아웃박스 지연(주문 커밋 → Kafka 도달)
- [ ] Grafana 대시보드에 아웃박스 `PENDING` 게이지 추가(현재 패널은 미구현 표시)
- [ ] JaCoCo 커버리지 측정, README에 수치 기입
- [ ] 병목 지점 확인: 폴링 주기 vs DB insert vs Kafka 발행 중 어디가 먼저 무너지는지
- [ ] README의 "측정 상태" 표를 실측값으로 갱신 (측정하지 않은 항목은 그대로 "측정 예정")
- [ ] `docs/interview-notes.md`의 "직접 겪은 뒤 채울 자리" 항목을 실제 경험으로 교체
- [ ] README 최종 퇴고: 문제 정의 → 아키텍처 → 결정 → 검증이 5분 안에 읽히는지 확인

### 완료 기준 (DoD)

- [ ] k6 결과 파일이 `k6/results/`에 있고, README에 수치와 실행 조건(VU 단계, 데이터 규모)이 함께 적혀 있다
- [ ] p99가 목표(300ms)를 넘었다면, 그 사실과 원인 가설이 README에 적혀 있다(실패도 결과다)
- [ ] Grafana에서 주문 지연·처리량·수동 확인 건수를 한 화면에서 볼 수 있다
- [ ] 면접 질문 15개에 스스로 답할 수 있고, 경험 기반 항목은 실제 사례가 들어가 있다
- [ ] 저장소를 공개해도 비밀값이 없다(`.env` 미커밋, 스크린샷에 자격증명 없음)

---

## 리스크와 대응

| 리스크 | 징후 | 대응 |
| --- | --- | --- |
| 첫 빌드에서 컴파일 오류가 쏟아진다 | `./gradlew build` 실패 | 1주차 첫날에 빌드부터 통과시킨다. 문서 작업은 그 뒤에 |
| 대사 기준일과 PG 파일 날짜가 계속 어긋난다 | `MISSING_IN_PG`가 매일 대량 발생 | 정산일 기준을 PG 지급일 기준으로 바꾸는 안을 검토(ADR 추가) |
| 부하 테스트 환경이 로컬이라 숫자가 의미 없다 | p99가 들쭉날쭉 | 실행 조건을 README에 명시하고, 절대값보다 병목 위치를 기록 |
| 3주를 넘긴다 | 2주차 DoD 미달 | 알림·DLT를 4주차로 미루고, 대사 정확도와 README를 먼저 끝낸다 |
