# 아키텍처

이 문서는 PayRecon의 컴포넌트, 흐름, 데이터 모델, 실패 시나리오별 대응을 정리한다.
문서의 구조와 코드가 어긋나면 코드가 아니라 이 문서를 먼저 고친다.

## 1. 컴포넌트

| 컴포넌트 | 모듈 | 책임 | 하지 않는 일 |
| --- | --- | --- | --- |
| `OrderController` | order-api | HTTP `POST /orders`, 요청 검증 | 금액 신뢰, 정산 반영 |
| `OrderService` | order-api | 주문 저장 + 아웃박스 기록(한 트랜잭션) | Kafka 발행 |
| `OutboxPublisher` | order-api | 미발행 이벤트 폴링 → 발행 → 상태 갱신 | 주문 로직 |
| `OrderPlacedListener` | settlement-worker | 역직렬화, 서비스 호출, ack/재시도 판단 | 집계 로직 |
| `SettlementService` | settlement-worker | 멱등 처리, 일별 집계, 원장 기록 | 대사 판단 |
| `ReconciliationService` | settlement-worker | 원장과 PG 파일 비교, 리포트 작성, 자동 보정 | PG 지급 실행 |
| `ReconciliationMatcher` | settlement-worker | 순수 함수: 주문번호 매칭과 불일치 분류 | DB·파일 접근 |
| `CorrectionPolicy` | settlement-worker | 불일치 → 자동 보정/수동 확인 결정 | 실제 보정 실행 |
| `ReconciliationJob` | settlement-worker | 매일 00:10 전날자 대사 트리거 | — |
| `ProcessedEventRetentionJob` | settlement-worker | 멱등키 TTL 정리 | — |

패키지 경계: `domain`(엔티티·순수 규칙), `application`(유스케이스·포트), `infrastructure`(JPA·Kafka·파일·스케줄러), `api`(인바운드 HTTP).
애플리케이션 계층은 포트 인터페이스에만 의존하므로, 단위 테스트는 가짜 구현으로 DB와 Kafka 없이 돈다.

## 2. 흐름 1: 주문 → 아웃박스 → Kafka → 정산 → 원장

```mermaid
sequenceDiagram
    autonumber
    participant C as 클라이언트
    participant A as order-api
    participant ODB as orders / outbox_event
    participant P as OutboxPublisher
    participant K as Kafka (order.placed.v1)
    participant W as settlement-worker
    participant SDB as processed_event / settlement / ledger_entry

    C->>A: POST /orders
    A->>A: 라인 합계로 금액 계산
    rect rgb(235, 245, 255)
    note over A,ODB: 한 트랜잭션 (OrderService.place)
    A->>ODB: insert orders
    A->>ODB: insert outbox_event (PENDING)
    end
    A-->>C: 201 Created (orderNo)
    loop 1초마다
        P->>ODB: PENDING을 id 오름차순으로 조회
        P->>K: send(key = orderNo, payload = OrderPlaced)
        P->>ODB: status = PUBLISHED, published_at 기록
    end
    K->>W: OrderPlaced 전달 (at-least-once)
    W->>SDB: exists(consumer_group, event_id)?
    alt 이미 처리됨
        W-->>K: ack (건너뜀)
    else 처리 필요
        rect rgb(240, 255, 240)
        note over W,SDB: 한 트랜잭션 (SettlementService.apply)
        W->>SDB: insert processed_event
        W->>SDB: settlement 일별 집계 upsert (gross/fee/net)
        W->>SDB: ledger_entry SALE(+), FEE(-)
        end
        W-->>K: ack
    end
```

**왜 폴러가 따로 있는가**: 발행을 요청 트랜잭션 안에서 하면 커밋 전에 메시지가 나가고, 커밋이 실패하면 유령 이벤트가 남는다.
발행을 아예 다른 스케줄러로 미루면 "커밋 후 발행 전"에 프로세스가 죽어도 이벤트는 DB에 남아 다음 폴링에서 나간다.
그 대가로 지연(최대 폴링 주기)과 중복 발행 가능성을 받아들인다. 중복은 소비자 멱등성이 흡수한다.

## 3. 흐름 2: 대사 배치

```mermaid
sequenceDiagram
    autonumber
    participant J as ReconciliationJob (00:10)
    participant R as ReconciliationService
    participant L as ledger_entry
    participant F as PG CSV
    participant M as ReconciliationMatcher
    participant C as CorrectionPolicy
    participant P as recon_report / recon_discrepancy

    J->>R: run(어제 날짜)
    R->>P: 오늘 리포트 COMPLETED? → force 없으면 종료
    R->>F: pg_settlement_yyyyMMdd.csv 읽기
    R->>P: 리포트 RUNNING 저장
    R->>L: settlement_date = 대상일 조회
    R->>R: SALE 엔트리만 주문번호로 접기
    R->>M: match(원장 스냅샷, PG 행)
    M-->>R: matched + 불일치 목록
    loop 불일치마다
        R->>C: decide(불일치)
        alt AUTO_CORRECTED
            R->>L: ADJUSTMENT 기록 (결정적 UUID)
        else MANUAL_REVIEW
            R->>P: 상세 행 저장
        end
    end
    R->>P: COMPLETED + 건수 확정
```

대사 기준 데이터는 **원장의 SALE 엔트리**다. PG 파일의 금액은 승인 금액이므로, 수수료(FEE)까지 더한 순액과 비교하면 항상 어긋난다.
이 "무엇을 무엇과 비교하는가"가 대사 구현에서 가장 자주 틀리는 지점이라 코드에서 `foldLedger`가 SALE만 고르는 이유를 주석으로 남겼다.

## 4. 이벤트 계약

토픽: `order.placed.v1` (파티션 3, key = `orderNo`, value = UTF-8 JSON 문자열)

```json
{
  "eventId": "3f1c1e6a-1f2b-4f7e-9b2c-8a0d9e7b6c11",
  "schemaVersion": 1,
  "orderNo": "ORD-20261211-8F3A2C1B",
  "sellerId": 7,
  "customerId": 42,
  "currency": "KRW",
  "totalAmount": 19800,
  "itemCount": 2,
  "placedAt": "2026-12-11T01:00:00Z"
}
```

| 필드 | 타입 | 의미 | 소비자 사용처 |
| --- | --- | --- | --- |
| `eventId` | UUID | 멱등키. 발행 재시도에도 값이 바뀌지 않는다 | `processed_event` 유니크 키 |
| `schemaVersion` | Int | 계약 버전. 현재 1 | 하위 호환 판단 |
| `orderNo` | String(40) | 주문번호. 파티션 키이자 대사 조인 키 | 원장·대사 |
| `sellerId` | Long | 셀러 | 정산 집계 단위 |
| `customerId` | Long | 고객 | 원장 추적(집계에는 미사용) |
| `currency` | String(3) | ISO 4217 | 정산 키의 일부 |
| `totalAmount` | Long | 승인 금액(원) | gross |
| `itemCount` | Int | 라인 수량 합 | 표시용 |
| `placedAt` | Instant | 주문 시각(UTC). KST 날짜로 정산일 계산 | 정산일 |

- 계약 사본은 두 모듈에 각각 있다(`order-api`/`settlement-worker`의 `domain/event/OrderPlaced.kt`). 공통 모듈을 만들지 않은 이유는 모듈 2개 규모에서 빌드 복잡도를 늘리지 않기 위해서다. 계약이 커지면 `event-contract` 모듈로 분리한다.
- 스키마를 바꾸면 `schemaVersion`을 올리고 두 모듈을 함께 배포한다. 필드 추가는 기본값을 두어 구버전 소비자가 무시할 수 있게 한다.

## 5. 데이터 모델

금액은 모두 **KRW 정수 원 단위 `bigint`** 이다. 통화별 소수 단위가 필요한 통화를 넣을 때는 `currency → minor unit` 표를 두고 변환 계층을 추가한다(지금은 하지 않았다).

### 5-1. `orders` (order-api)

| 컬럼 | 타입 | 제약 | 설명 |
| --- | --- | --- | --- |
| `id` | bigserial | PK | |
| `order_no` | varchar(40) | unique `uk_orders_order_no` | 외부 노출 주문번호 `ORD-yyyyMMdd-XXXXXXXX` |
| `seller_id` | bigint | not null | 정산 단위 |
| `customer_id` | bigint | not null | |
| `currency` | varchar(3) | not null | |
| `total_amount` | bigint | not null | 서버가 라인에서 계산 |
| `item_count` | integer | not null | |
| `items_snapshot` | text | not null | 라인 JSON 스냅샷 |
| `status` | varchar(20) | not null | `PLACED`, `CANCELLED` |
| `placed_at` | timestamptz | not null | |
| `created_at` | timestamptz | not null | |
| `version` | bigint | not null, `@Version` | 낙관적 락 |

### 5-2. `outbox_event` (order-api)

| 컬럼 | 타입 | 제약 | 설명 |
| --- | --- | --- | --- |
| `id` | bigserial | PK | 폴링 정렬 기준 |
| `event_id` | uuid | unique `uk_outbox_event_event_id` | 이벤트 멱등키 |
| `aggregate_type` | varchar(40) | not null | `ORDER` |
| `aggregate_id` | varchar(64) | not null | 주문번호 = 파티션 키 |
| `event_type` | varchar(60) | not null | `OrderPlaced` |
| `payload` | text | not null | 이벤트 JSON |
| `status` | varchar(20) | not null | `PENDING`, `PUBLISHED`, `DEAD` |
| `attempt_count` | integer | not null default 0 | |
| `last_error` | text | null | 마지막 발행 오류(1,000자 절단) |
| `occurred_at` | timestamptz | not null | |
| `published_at` | timestamptz | null | |

인덱스 `ix_outbox_event_status_id (status, id)` — 폴러의 실제 조회 순서와 같게 둔다.

### 5-3. `processed_event` (settlement-worker)

| 컬럼 | 타입 | 제약 | 설명 |
| --- | --- | --- | --- |
| `id` | bigserial | PK | |
| `consumer_group` | varchar(80) | unique(와 묶음) | 소비자 그룹 |
| `event_id` | uuid | unique(와 묶음) | 이벤트 멱등키 |
| `order_no` | varchar(40) | not null | 장애 추적용 |
| `processed_at` | timestamptz | not null | |
| `expires_at` | timestamptz | not null | TTL(기본 7일) |

유니크 제약 `uk_processed_event_group_event (consumer_group, event_id)` — 중복 소비를 막는 실제 장치.

### 5-4. `settlement` (settlement-worker)

| 컬럼 | 타입 | 제약 | 설명 |
| --- | --- | --- | --- |
| `id` | bigserial | PK | |
| `seller_id` | bigint | unique(와 묶음) | |
| `settlement_date` | date | unique(와 묶음) | 주문 시각의 KST 날짜 |
| `currency` | varchar(3) | unique(와 묶음) | |
| `gross_amount` | bigint | not null default 0 | 승인 금액 합 |
| `fee_amount` | bigint | not null default 0 | 수수료 합 |
| `net_amount` | bigint | not null default 0 | gross − fee |
| `order_count` | integer | not null default 0 | 반영된 주문 수 |
| `status` | varchar(20) | not null | `OPEN`, `CONFIRMED`, `PAID` |
| `version` | bigint | not null, `@Version` | 동시 집계 충돌 감지 |

유니크 제약 `uk_settlement_seller_date (seller_id, settlement_date, currency)`.

### 5-5. `ledger_entry` (settlement-worker)

| 컬럼 | 타입 | 제약 | 설명 |
| --- | --- | --- | --- |
| `id` | bigserial | PK | |
| `order_no` | varchar(40) | not null | 대사 조인 키 |
| `seller_id` | bigint | not null | 자동 보정은 0(미상) |
| `entry_type` | varchar(20) | unique(와 묶음) | `SALE`, `FEE`, `REFUND`, `ADJUSTMENT` |
| `amount` | bigint | not null | 부호 있음: 매출 +, 수수료 − |
| `currency` | varchar(3) | not null | |
| `settlement_date` | date | not null | |
| `source_event_id` | uuid | unique(와 묶음) | 원본 이벤트, 보정은 결정적 UUID |
| `occurred_at` | timestamptz | not null | |
| `created_at` | timestamptz | not null | |

유니크 제약 `uk_ledger_entry_source (source_event_id, entry_type)` — 같은 이벤트가 같은 종류의 원장 행을 두 번 만들지 못한다.
`REFUND` 타입은 자리만 있고 취소·환불 흐름은 아직 없다(6절 참고).

### 5-6. `recon_report` (settlement-worker)

| 컬럼 | 타입 | 제약 | 설명 |
| --- | --- | --- | --- |
| `id` | bigserial | PK | |
| `recon_date` | date | unique `uk_recon_report_date` | 하루에 리포트 하나 |
| `pg_file_name` | varchar(200) | not null | 읽은 파일명 |
| `status` | varchar(20) | not null | `RUNNING`, `COMPLETED`, `FAILED` |
| `matched_count` | integer | not null default 0 | 일치 건 |
| `mismatch_count` | integer | not null default 0 | 자동 보정 + 수동 확인 |
| `auto_corrected_count` | integer | not null default 0 | |
| `manual_review_count` | integer | not null default 0 | |
| `started_at` | timestamptz | not null | |
| `finished_at` | timestamptz | null | |

### 5-7. `recon_discrepancy` (settlement-worker, 리포트 상세)

| 컬럼 | 타입 | 제약 | 설명 |
| --- | --- | --- | --- |
| `id` | bigserial | PK | |
| `report_id` | bigint | FK → `recon_report.id` | |
| `order_no` | varchar(40) | not null | |
| `discrepancy_type` | varchar(30) | not null | `AMOUNT_MISMATCH`, `MISSING_IN_PG`, `MISSING_IN_LEDGER`, `DUPLICATE_IN_PG`, `CURRENCY_MISMATCH` |
| `ledger_amount` | bigint | null | 원장 쪽 금액(없으면 null) |
| `pg_amount` | bigint | null | PG 쪽 금액(없으면 null) |
| `resolution` | varchar(20) | not null | `AUTO_CORRECTED`, `MANUAL_REVIEW`, `RESOLVED` |
| `detail` | varchar(500) | null | 차액·건수 등 사람이 읽을 설명 |
| `created_at` | timestamptz | not null | |

## 6. 상태 전이

- `outbox_event.status`: `PENDING → PUBLISHED`, `PENDING → DEAD`(재시도 한도 초과). `DEAD`는 자동 복구하지 않는다.
- `settlement.status`: `OPEN → CONFIRMED → PAID`. 집계는 `OPEN`에서만 가능하다.
- `recon_report.status`: `RUNNING → COMPLETED | FAILED`. 재실행은 `RUNNING`으로 되돌려 다시 계산한다.
- `recon_discrepancy.resolution`: `AUTO_CORRECTED`는 원장에 `ADJUSTMENT`가 함께 생긴다. `MANUAL_REVIEW`는 사람이 확인한 뒤 `RESOLVED`로 바꾸는 것을 전제로 하지만, 그 변경 API는 아직 없다(로드맵 2주차).

## 7. 실패 시나리오와 대응

| 시나리오 | 무슨 일이 생기나 | 이 프로젝트의 대응 | 코드 위치 |
| --- | --- | --- | --- |
| **중복 소비** (at-least-once) | 같은 주문이 정산에 두 번 잡혀 셀러에게 두 배 지급 | ① `exists` 빠른 경로 ② 같은 트랜잭션에서 `processed_event` insert ③ 유니크 제약 위반은 **멱등키(processed_event) 기준으로만** 중복으로 판정. 정산 테이블 유니크 위반은 경합으로 보고 재시도 | `SettlementService.apply`, `ProcessingFailureClassifier`, `OrderPlacedListener` |
| **중복 발행** (폴러가 상태 갱신 전에 죽음) | 같은 이벤트가 두 번 발행 | 이벤트 `eventId`가 같으므로 위의 멱등 처리로 흡수 | `OutboxPublisher`, `ProcessedEvent` |
| **순서 뒤바뀜** | 파티션이 다르면 이벤트 순서가 뒤집힘 | 집계는 증분 합이라 순서 무관. 같은 주문의 전이는 `orderNo`를 파티션 키로 써서 같은 파티션에 보낸다 | `OrderPlacedListener`, `Settlement` |
| **부분 실패** (집계 저장 후 원장 실패) | 정산 금액과 원장 합계가 어긋남 | 멱등 기록·집계·원장을 한 트랜잭션으로 묶어 전부 반영 또는 전부 롤백 | `SettlementService.apply` |
| **발행 실패** (브로커 장애) | 주문은 커밋됐는데 이벤트가 안 나감 | `PENDING` 유지 + `attemptCount` 증가, 다음 폴링에서 재시도. 한도 초과 시 `DEAD` | `OutboxPublisher`, `OutboxEvent.markFailed` |
| **소비 실패** (DB 장애·경합) | 오프셋이 커밋되지 않음 | 실패를 분류해 지수 백오프로 재시도(경합은 더 짧게). 재시도 사이 중복은 멱등 처리로 흡수 | `ProcessingFailureClassifier`, `KafkaReliabilityConfig` |
| **재시도 소진** | 같은 레코드가 계속 실패 | 원본 레코드를 `order.placed.v1.DLT`로 보낸다. DLT 발행이 성공한 뒤에만 원본 offset을 커밋 | `KafkaReliabilityConfig` |
| **poison message** (깨진 JSON) | 같은 메시지를 무한 재시도 | 재시도해도 같으므로(영구 오류) 곧바로 DLT로 보낸다 | `OrderPlacedListener`, `KafkaReliabilityConfig` |
| **DLT 재처리** | 고친 뒤 다시 처리해야 함 | `POST /admin/dlt/replay`가 원본 토픽으로 재발행. 재처리 횟수가 상한을 넘으면 quarantine 토픽으로 격리해 루프를 끊는다 | `DltReplayService`, `DltAdminController` |
| **대사 불일치: 금액 차이** | 어느 쪽이 맞는지 알 수 없음 | 자동 보정 금지, `AMOUNT_MISMATCH` + `MANUAL_REVIEW` | `CorrectionPolicy` |
| **대사 불일치: PG에만 있는 소액** | PG는 지급했는데 원장에 없음 | 1,000원 이하 단건만 `ADJUSTMENT` 기록 후 `AUTO_CORRECTED` | `CorrectionPolicy`, `ReconciliationService.adjustLedger` |
| **대사 불일치: 원장에만 있음** | PG 반영 지연일 수도, 실제 누락일 수도 | `MISSING_IN_PG` + 수동 확인(다음날 재대사로 자연 해소되는 경우가 많다) | `ReconciliationMatcher` |
| **PG 파일 없음/형식 오류** | 대사 자체가 불가 | 줄 번호를 포함한 예외로 실패, 트랜잭션 롤백으로 리포트 미완료 유지 | `CsvPgSettlementReader` |
| **대사 재실행** | 같은 보정이 두 번 기록될 수 있음 | 보정 `source_event_id`를 (주문번호, 대사일)에서 만든 결정적 UUID로 두고, 존재 확인 후 기록 | `ReconciliationService.deterministicId` |
| **두 인스턴스 동시 대사** | 같은 날짜 리포트 경합 | `recon_date` 유니크 + 재실행 시 status 확인. 다중 인스턴스 배치 락은 아직 없다(로드맵) | `recon_report` 유니크 제약 |

## 8. 운영 파라미터

| 파라미터 | 기본값 | 위치 | 의미 |
| --- | --- | --- | --- |
| 아웃박스 폴링 주기 | 200ms | `payrecon.outbox.poll-interval-ms` | 짧을수록 지연↓, DB 조회↑ |
| 아웃박스 배치 크기 | 500 | `payrecon.outbox.batch-size` | 한 번에 읽어 비동기로 발행할 최대 건수. [예상] 상한 2,000~2,500건/초(load-test 4-2절) |
| 발행 재시도 한도 | 5 | `payrecon.outbox.max-attempts` | 넘으면 `DEAD` |
| 수수료율 | 0.033 | `payrecon.settlement.fee-rate` | 원 단위 HALF_UP |
| 대사 시각 | 매일 00:10 KST | `payrecon.recon.cron` | 전날자 대사 |
| PG 파일 디렉터리 | `./sample-data` | `payrecon.recon.pg-file-directory` | 파일명 `pg_settlement_yyyyMMdd.csv` |
| 자동 보정 상한 | 1,000원 | `CorrectionPolicy.MAX_AUTO_CORRECTION_AMOUNT` | 코드 상수(설정으로 빼는 것이 다음 단계) |
| 멱등키 TTL | 7일 | `ProcessedEventStoreAdapter.TTL` | 재배달·재처리 창구를 덮는 값 |
| 재시도 백오프(일시 장애) | 200ms→800ms, 3회 | `payrecon.retry.transient` | 지터 포함. 소진 시 DLT |
| 재시도 백오프(경합) | 10ms→200ms, 5회 | `payrecon.retry.contention` | 정산 유니크 위반·낙관적 락 |
| DLT / quarantine / 재처리 | `order.placed.v1.DLT` / `.QUARANTINE` / `/admin/dlt/replay` | `payrecon.dlt` | 자세한 내용은 `docs/failure-handling.md` |
| 멱등키 정리 | 매일 04:30 KST | `payrecon.retention.cron` | |
| 컨슈머 동시성 | 3 | `spring.kafka.listener.concurrency` | 토픽 파티션 수와 일치 |

## 9. 의도적으로 하지 않은 것

스켈레톤의 범위를 좁히려고 뺀 것들이다. 면접에서 "왜 없냐"를 물으면 이 목록이 답이 된다.

- **취소·환불**: `OrderStatus.CANCELLED`, `LedgerEntryType.REFUND`는 자리만 있다. 취소 이벤트와 역분개 흐름은 없다.
- **정산 확정·지급 실행**: `Settlement.confirm()`/`markPaid()`는 있지만 이를 호출하는 스케줄러·API·은행 연동은 없다.
- **주문 라인 정규화**: `order_line` 테이블 대신 `items_snapshot` JSON. 라인 단위 집계(상품별 매출)가 필요해지면 그때 분리한다.
- **DLT 재처리 자동화**: DLT·quarantine은 토픽으로 두고 재처리 API까지 만들었다. 격리된 레코드를 자동으로 다시 투입하는 경로와 관리 화면은 없다(`docs/failure-handling.md`).
- **대사 리포트 알림**: 메트릭 카운터만 올린다. Slack·메일 알림은 로드맵 2주차.
- **관리자 인증**: `/admin/recon`에 인증이 없다. 로컬 전용이며 운영 전 필수 보완 항목.
- **다중 인스턴스 배치 락**: ShedLock 같은 분산 락이 없다. 앱을 2개 이상 띄우면 대사가 겹칠 수 있다.
- **PG API 연동**: 파일만 읽는다. PG별 다운로드 어댑터는 `PgSettlementReader` 포트 뒤에 붙인다.
