# 실패 처리: 분류 → 재시도 → DLT → 재처리 → 격리

정산 소비자는 at-least-once로 이벤트를 받는다. 그래서 실패를 다루는 일은 "예외를 잡는 일"이 아니라
**"이 실패가 무엇인지 먼저 정하는 일"**이다. 이 문서는 그 판단 기준과, 판단에 따라 이벤트가 흘러가는 경로를 적는다.

- 코드: `OrderPlacedListener`, `ProcessingFailureClassifier`, `KafkaReliabilityConfig`, `DltReplayService`, `DltAdminController`
- 설정: `application.yml`의 `payrecon.retry`, `payrecon.dlt`
- 테스트: `SettlementReliabilityIntegrationTest`(Testcontainers Postgres + 실제 Kafka 브로커)

## 1. 왜 분류가 먼저인가 (D2 사례)

2026-12-11 부하·대사 실험에서 주문 79,712건 중 `processed_event`가 79,711건이었다. 1건이 사라졌고,
대사 배치가 그 주문(`ORD-20261211-FE38D938`, PG 67,254원)을 `MISSING_IN_LEDGER`로 잡아냈다.

원인은 DLT가 없어서가 아니었다. 정산 테이블 유니크 제약 `uk_settlement_seller_date` 위반(PG 로그 20:53:03.538, seller 2)이
났을 때, 리스너가 `DataIntegrityViolationException`을 **"중복 소비"로 오인해 ack**했다. 트랜잭션은 전부 롤백됐는데
offset만 커밋되어 이벤트가 사라졌다. **실패를 성공으로 오인해서** 잃은 것이다.

그래서 이 프로젝트에서 중복을 판정하는 근거는 **`processed_event`(멱등키) 행 하나뿐**이다.
정산 유니크 위반은 중복이 아니라 "같은 셀러·일자 행을 두 이벤트가 동시에 만들려다 한쪽이 진" **경합**이고,
경합은 버리지 않고 **처음부터 다시 실행**한다. DLT만 붙였다면 이 버그는 그대로 남았을 것이다.

## 2. 분류 표

| 분류 | 판단 근거 | 예 | 처리 |
| --- | --- | --- | --- |
| 중복 | `processed_event`에 (consumer_group, event_id) 행이 이미 있음 | Kafka 재전달, 아웃박스 중복 발행 | 아무 것도 하지 않고 offset 커밋 |
| 이미 반영됨 | `uk_processed_event_group_event`, `uk_ledger_entry_source` 위반 = 다른 트랜잭션이 이미 커밋함 | 동시 소비 경합의 승자 쪽이 이미 반영, TTL로 멱등키가 지워진 뒤 재배달 | offset 커밋(로그 WARN) |
| 경합(contention) | `uk_settlement_seller_date` 위반, 낙관적/비관적 락, SQLState 40001·40P01, 이름을 모르는 유니크 위반(23505) | 같은 셀러 일별 정산 행에 동시 유입, 동시 대사 | 짧은 지수 백오프로 재시도(기본 10ms→최대 200ms, 5회) → 소진 시 DLT |
| 일시 장애(transient) | 위에 해당하지 않는 예외 | DB 연결 끊김, 쿼리 타임아웃, 브로커 일시 오류 | 지수 백오프 재시도(기본 200ms→800ms, 3회) → 소진 시 DLT |
| 영구 오류(permanent) | payload 역직렬화 실패(Jackson), 유니크가 아닌 무결성 위반(NOT NULL·FK 등) | 깨진 JSON, 스키마와 맞지 않는 메시지, NOT NULL 위반 | 재시도 없이 곧바로 DLT |

판단은 한 곳(`ProcessingFailureClassifier`)에서만 한다. 리스너는 그 결과로 **offset을 커밋할지(중복·이미 반영됨),
예외를 던질지(경합·일시·영구)** 만 정하고, 백오프 정책도 같은 분류를 읽는다.

**처리 성공의 정의**: 멱등키 기록 + 원장 + 정산 집계가 **같은 트랜잭션에서 커밋된 상태**다.
그 상태가 아니면 offset을 커밋하지 않는다. 반쯤 반영된 정산은 남기지 않는다.

## 3. 재시도와 DLT

`DefaultErrorHandler` + `DeadLetterPublishingRecoverer` 조합이다.

- 재시도는 레코드 하나를 붙잡고 소비 스레드에서 기다린다. 대기는 `JitteredBackOff`(지수 + 지터)로 계산한다.
  지터를 넣는 이유는 같은 순간에 실패한 레코드들이 같은 시각에 다시 몰리지 않게 하려는 것이다.
  (이전에는 1초 고정 백오프여서, 낙관적 락 충돌 386회가 겹칠 때 소비가 사실상 멈추는 구간이 있었다.)
- 재시도를 소진하면 원본 레코드를 `order.placed.v1.DLT`로 보낸다. 원본 payload·키는 그대로다.
- **커밋 시점**: `ack-mode: record`에서 컨테이너는 *복구(DLT 발행)에 성공한 레코드만* 커밋한다.
  `setFailIfSendResultIsError(true)`라 DLT 발행이 실패하면 복구도 실패로 남고 offset은 커밋되지 않는다.
  즉 **DLT에 들어간 뒤에만 원본 offset이 넘어간다.** 브로커에 DLT 토픽이 없거나 발행이 계속 실패하면
  소비는 그 파티션에서 멈춘 채 재시도한다 — 이벤트를 잃는 것보다 멈추는 쪽을 택했다.

파라미터(기본값):

| 파라미터 | 기본값 | 의미 |
| --- | --- | --- |
| `payrecon.retry.transient.initial-ms` / `max-ms` / `multiplier` / `max-retries` / `jitter` | 200 / 800 / 2.0 / 3 / 0.2 | 일시 장애 재시도 |
| `payrecon.retry.contention.initial-ms` / `max-ms` / `multiplier` / `max-retries` / `jitter` | 10 / 200 / 2.0 / 5 / 0.3 | 경합 재시도 |
| `payrecon.dlt.topic` | `order.placed.v1.DLT` | 재시도 소진 레코드 보관 |
| `payrecon.dlt.quarantine-topic` | `order.placed.v1.QUARANTINE` | 재처리 상한을 넘긴 레코드 보관 |
| `payrecon.dlt.max-replay-attempts` | 2 | 한 레코드를 원본 토픽으로 다시 보내는 최대 횟수 |
| `payrecon.dlt.replay-group` | `settlement-worker-dlt-replay` | 재처리 진행 지점을 남기는 컨슈머 그룹 |
| `payrecon.dlt.replay-limit` | 100 | 재처리 요청 1회의 최대 건수 |

## 4. DLT 레코드

payload는 원본 그대로다. 무엇이 왜 실패했는지는 헤더로 남긴다.

| 헤더 | 값 | 출처 |
| --- | --- | --- |
| `kafka_dlt-original-topic` / `-partition` / `-offset` | 원본 위치 | Spring Kafka |
| `kafka_dlt-original-consumer-group` | `settlement-worker` | Spring Kafka |
| `kafka_dlt-exception-fqcn` / `-cause-fqcn` / `-message` / `-stacktrace` | 원인 예외 | Spring Kafka |
| `x-failure-at` | DLT로 보낸 시각(ISO-8601) | 이 프로젝트 |
| `x-failure-classification` | `CONTENTION` / `TRANSIENT` / `PERMANENT` | 이 프로젝트 |
| `x-failure-reason` | 가장 안쪽 원인 한 줄(클래스 + 메시지, 300자) | 이 프로젝트 |
| `x-replay-count` | 원본 토픽으로 다시 나간 횟수(재처리 시 증가) | 이 프로젝트 |

## 5. 재처리 절차

```bash
# DLT에 쌓인 레코드를 원본 토픽으로 다시 보낸다. 최대 100건.
curl -X POST 'http://localhost:8082/admin/dlt/replay?limit=100'
```

응답은 `{"replayed":3,"failed":0,"failures":[]}` 형태다. 실패하면 그 레코드의 파티션·오프셋과 사유를 담고
**그 자리에서 멈춘다**(그 뒤 레코드는 다음 요청에서 다시 읽힌다).

- 재발행되는 레코드의 payload·키는 그대로다. 헤더에 `x-replayed-from-dlt: true`, `x-replay-at`, 증가한 `x-replay-count`를 붙이고,
  이전 실패의 흔적인 `kafka_dlt-*`, `x-failure-*`, `x-replay-*` 헤더는 걷어낸다.
- 진행 지점은 전용 컨슈머 그룹에 남기므로, 같은 요청을 두 번 호출해도 이미 내보낸 레코드를 다시 내보내지 않는다.
- 재처리는 사람이 원인을 고친 뒤 실행하는 것이 전제다. 원인을 고치지 않으면 아래 격리로 간다.
- 여전히 멱등키가 남아 있는 이벤트는 `processed_event` 확인에서 걸러지므로 두 번 집계되지 않는다.

## 6. 무한 루프 차단 (quarantine)

재처리한 이벤트가 또 실패하면 DLT로 돌아온다. 그대로 두면 "DLT → 재처리 → 실패 → DLT"가 영원히 반복된다.
그래서 DLT로 보낼 때 `x-replay-count`를 보고, **`max-replay-attempts`(기본 2)를 넘긴 레코드는 DLT가 아니라
`order.placed.v1.QUARANTINE`으로 보낸다.** quarantine은 자동으로 다시 꺼내지 않는다. 원인을 고친 뒤
payload를 직접 점검하고, 필요하면 수동으로 원본 토픽에 다시 발행한다.

## 7. 대사가 최종 안전망인 이유

위 경로가 모두 정상이어도 "정산에 없는데 PG에는 있는" 주문은 생길 수 있다(발행 실패, 장기 장애, 사람의 실수).
그래서 이 프로젝트는 정합성의 최종 판정을 **매일 00:10의 PG 정산 파일 대사**에 둔다.
DLT·격리는 "이벤트를 잃지 않는" 장치이고, 대사는 "잃었거나 틀어진 것을 반드시 발견하는" 장치다.
이번 D2도 소비 경로를 고치는 동시에, 대사가 1건을 정확히 지목해 냈기 때문에 원인을 특정할 수 있었다.

## 8. 운영 시 확인할 것

- **토픽 사전 생성**: DLT·quarantine 토픽을 원본과 같은 파티션 수로 미리 만들어 둔다.
  브로커가 `auto.create.topics.enable=false`면 DLT 발행이 실패하고, 그동안 해당 파티션 소비가 멈춘다(유실은 없다).
- **경보**: `payrecon.settlement.event.failures{classification}` 카운터의 증가율, DLT·quarantine 토픽의 lag과 건수.
- **인증 없음**: `/admin/dlt/replay`는 인증이 없다. 운영 전 관리자 인증과 감사 로그(누가 몇 건을 재처리했는지)가 필요하다.

## 9. 남은 위험

- 재시도 중 소비 스레드가 대기하므로, 특정 파티션에 실패가 몰리면 그 파티션의 처리량이 줄어든다(다른 파티션은 계속 돈다).
  처리량이 문제가 되면 non-blocking retry(`@RetryableTopic`)로 바꿔야 한다. 지금은 순서 보존과 단순함을 택했다.
- 격리된 레코드를 다시 투입하는 자동 경로는 없다(사람이 판단한다). 건수와 사유를 보는 관리 화면도 아직 없다.
- DLT 발행이 계속 실패하면 소비가 그 파티션에서 멈춘다. 이는 의도한 안전 동작이지만, 알람이 없으면 조용히 멈춘 것처럼 보인다.
