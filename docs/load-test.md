# 부하 테스트와 정합성 하네스

이 문서는 `k6/spike-orders.js`, `scripts/spike-run.sh`, `scripts/failure-injection.sh`,
`scripts/verify-consistency.sql` 이 무엇을 어떻게 확인하는지, 그리고 **무엇을 확인하지 않는지**를 적는다.

> **측정 이력이 없다.**
> 이 저장소의 어떤 부하 결과도 아직 실제로 측정한 값이 아니다. 이 문서에서 숫자는 두 가지로만 나온다.
> **[예상]** 은 코드·설정에서 계산해 낸 추정(근거를 함께 적었다), **[측정 필요]** 는 이 환경에서 알 수 없어
> 사용자가 직접 돌려야 하는 값이다. 이 문서 어디에도 측정하지 않은 값을 측정값처럼 적지 않았다.

---

## 1. 이 하네스가 답하는 두 가지 질문

| 질문 | 무엇으로 답하나 | 왜 따로 보나 |
| --- | --- | --- |
| **얼마나 받을 수 있는가** (용량·무릎 지점) | `PROFILE=baseline` 의 도착률별 p99·실패율 | 트래픽 절대량은 노트북 코어·메모리·Postgres 설정에 좌우된다. 정합성과 섞으면 "느려서 못 넣은 것"과 "빠졌거나 두 번 들어간 것"이 구분되지 않는다 |
| **몰려도 돈이 틀어지지 않는가** (정합성) | 드레인 후 `verify-consistency.sql` 의 21개 불변식(대조군 포함) | 정합성은 부하량과 무관하게 참이어야 한다. 초당 1,000건을 못 받아도, 받은 주문은 정확히 한 번 정산되어야 한다 |

그래서 스크립트는 **부하 → 드레인 → 정합성 판정** 순서로 돌고, 종료 코드는 오직 정합성 위반에만 반응한다.
k6 의 threshold 실패(포화 시 정상)는 종료 코드에 넣지 않는다.

### 1-1. 왜 30,000/초가 아니라 30,000건인가 (기본값의 근거)

`PROFILE=flat` 의 기본값은 `RATE=1000`, `DURATION=30s`, 즉 **30,000건**이다.
예전 기본값은 `RATE=30000`(90만 건)이었지만, 그 숫자는 **이 시스템의 처리량으로 설명할 수 없다**.
단일 Postgres 한 대·단일 order-api 컨테이너(커넥션 풀 10)·단일 k6 인스턴스 조합에서 30,000/s 는
애플리케이션이 아니라 측정 환경이 먼저 무너지는 숫자이고, `dropped_iterations > 0` 이 섞인 실행의 p99 는
"이 시스템의 지연"이라고 부를 수 없다.

그래서 기본값을 **측정·설명 가능한 규모**로 내리고, 대신 *같은 조건의 비교*로 말한다.

| 축 | 예전 기본값 | 지금 기본값 | 왜 이 값인가 |
| --- | --- | --- | --- |
| flat 도착률 | 30,000/s (90만 건) | **1,000/s (30,000건)** | 30초 안에 넣고, 드레인까지 끝내고, 발생기가 막히지 않는(`dropped_iterations=0`) 규모. 1,000/s 는 커넥션 풀 10·배치 크기·폴링 주기로 산수가 맞는 숫자다 |
| baseline 최대 | 2,000/s | **1,200/s** | 무릎을 찾는 구간의 **시작값**일 뿐이다. baseline 을 돌려 실제 무릎을 찾으면 `PEAK_RATE` 를 그 값으로 바꿔 쓴다 |
| spike 급증 | baseline×2 | **baseline×1.5 (기본 1,800/s)** | 1.5배는 급증과 회복을 같은 실행에서 관찰할 수 있는 폭이다. 2배는 앱·DB·k6 가 같이 무너져 "어디서 무너졌는지"가 구분되지 않는다 |
| soak | 720/s × 30분 | **600/s × 30분 (108만 건)** | 무릎의 50%에서 30분을 버티는지. 길게 봐야 보이는 누수·풀 고갈·디스크 증가용 |

핵심은 **before/after 를 같은 조건에서 말할 수 있다**는 점이다. 아웃박스 발행 상한(4-2절)이
100건/초이던 때와 그것을 끌어올린 뒤에, 같은 `PROFILE=flat`(1,000/s × 30초)으로 돌려
**드레인 소요 시간**과 `order_created_201` 을 비교하면 개선이 숫자로 드러난다.
30,000/s 실험은 그 비교에 쓸 수 없다(양쪽 모두 드레인이 끝나지 않아 차이가 보이지 않는다).

> [예상] 은 코드·설정에서 계산한 값, [측정] 은 실제로 돌려서 나온 값이다. 이 문서에 [측정] 값은 아직 0개다.

더 큰 숫자를 보고 싶으면 기본값을 바꾸지 말고 `RATE=30000 DURATION=30s` 처럼 **명시**한다.
그 실행은 "정합성 검증"이 아니라 "어디서 무너지는지 보는 실험"으로 읽고 `dropped_iterations` 를 함께 인용한다.
정합성만 보려면 `RATE=300 DURATION=30s`(9,000건)처럼 드레인이 확실히 끝나는 규모로 돌린다.

---

## 2. 전제

| 항목 | 필요한 것 | 확인 |
| --- | --- | --- |
| 컨테이너 | Docker Desktop + Compose v2 (데몬 실행 중) | `docker compose version` |
| 부하 발생기 | k6 v0.50 이상 (`k6 --version`) | 없으면 `K6_BIN=/path/to/k6` 로 경로 지정 |
| 기타 | bash, curl, python3 | 스크립트가 시작할 때 검사하고 없으면 무엇이 없는지 알려 준다 |
| 포트 | 8081(order-api), 8082(settlement-worker), 5432, 9092, 9090, 3000 | 비어 있어야 한다 |
| 빌드 시간 | 첫 실행은 앱 이미지 2개를 빌드한다 | [측정 필요] 환경에 따라 수 분 |
| 디스크 | 볼륨·WAL·결과 파일 | 아래 4-3절 |

앱 이미지는 `docker compose --profile app up -d --build` 로 뜬다. 두 앱 모두 Flyway 로 스키마를 만든다
(`flyway_order_api`, `flyway_settlement_worker`). 하네스는 그 뒤에 `/actuator/health` 가 UP 이 될 때까지 기다린다.

---

## 3. 실행

### 3-1. 스파이크/부하 + 정합성 (한 번에)

```bash
scripts/spike-run.sh --profile flat        # 1,000/s × 30s = 30,000건 (기본)
scripts/spike-run.sh --profile baseline    # 0 → 1,200/s, 5분
scripts/spike-run.sh --profile spike       # 1분 600/s → 30s 1,800/s → 1분 600/s
scripts/spike-run.sh --profile soak        # 600/s × 30분 (108만 건)
```

동작 순서:

1. `docker compose --profile app down -v` — **빈 DB 에서 시작**(행 수 비교가 모호해지지 않게). `--keep-data` 로 끌 수 있다.
2. `docker compose --profile app up -d --build`
3. postgres/kafka health, `:8081`·`:8082` `/actuator/health` 대기
4. k6 실행 (`RATE`/`DURATION`/`PEAK_RATE` 등 환경변수를 그대로 전달)
5. **아웃박스 드레인 대기**: `outbox_event.status='PENDING'` 이 0 이 될 때까지 폴링(기본 900초)
6. 원장의 **정산일마다** PG 정산 CSV 를 만들어 대사 실행(정상 1회) → 불일치 0 확인
7. **대조군**: 그중 한 날짜의 한 줄 금액을 +1 로 바꾼 CSV 로 다시 대사 → 1건이 잡히는지 확인
8. `verify-consistency.sql` 로 불변식 판정 → 결과 표 출력
9. `sample-data/` 에 임시로 넣었던 CSV 는 원상복구(생성본은 결과 디렉터리에 남는다)

종료 코드: 정합성 위반이 있으면 1, 없으면 0.

### 3-2. 소비자 장애 주입

```bash
scripts/failure-injection.sh                       # k6 10초 후 worker kill → 30초 정지 → 재기동
scripts/failure-injection.sh --down-after 5 --down-for 60
```

부하를 백그라운드로 돌리다가 `--down-after` 초 뒤 `docker compose kill settlement-worker`(SIGKILL),
`--down-for` 초 뒤 `docker compose start settlement-worker` 로 되살린다.
그 다음은 3-1 의 5~8 단계와 같다.

### 3-3. 공통 옵션과 환경변수

| 이름 | 기본값 | 의미 |
| --- | --- | --- |
| `--keep-data` | 꺼짐 | 볼륨·DB 를 지우지 않고 이어서 측정. 이전 실행 데이터가 남으므로 `HTTP 201 ↔ orders` 검사는 자동으로 건너뛴다(SKIP) |
| `--no-build` | 꺼짐 | 이미지 재빌드 없이 기동(두 번째 실행부터 시간 절약) |
| `RATE` | 프로파일별 | 목표 도착률(건/초). flat=`FLAT_RATE`(1000), spike=`PEAK_RATE`×`SPIKE_FACTOR`(1800), soak=`PEAK_RATE`×`SOAK_FACTOR`(600) |
| `FLAT_RATE` | `1000` | flat 의 목표 도착률. 30초면 30,000건 |
| `DURATION` | `30s` | flat 의 부하 시간, **spike 에서는 급증 구간 길이** |
| `PEAK_RATE` | `1200` | baseline 이 올라갈 최대 도착률(시작값), spike/soak 기본값의 기준 |
| `SPIKE_FACTOR` | `1.5` | 급증 도착률 = `PEAK_RATE` × 이 값 |
| `SOAK_FACTOR` | `0.5` | soak 도착률 = `PEAK_RATE` × 이 값 |
| `BASELINE_MINUTES` | `5` | baseline 상승 구간(1분씩 5단계) |
| `BASE_RATE` | `600` | spike 앞뒤 baseline 도착률 (= `PEAK_RATE`의 50%) |
| `SOAK_DURATION` | `30m` | soak 길이 |
| `SELLERS` | `20` | sellerId 난수 범위(1..SELLERS) |
| `PRE_ALLOCATED_VUS` | `ceil(rate×0.05)` | 미리 띄울 VU 수(평균 지연 50ms 가정) |
| `MAX_VUS` | `ceil(rate×0.2)` | 최대 VU 수(평균 지연 200ms 가정) |
| `BASE_URL` | `http://localhost:8081` | 주문 API |
| `OUTBOX_TIMEOUT` | `900` | 드레인 최대 대기(초) |
| `RECON_DATE` | 없음 | 대사할 날짜를 하나로 고정(기본: 원장에 있는 모든 정산일) |
| `FEE_RATE` | `application.yml` 의 값(0.033) | 금액 검증식에 쓰는 수수료율 |

`PRE_ALLOCATED_VUS`/`MAX_VUS` 기본값의 근거: constant-arrival-rate 는 **VU 수 ÷ 평균 지연** 만큼의 도착률을 낸다.
기본 1,000/s 에서 지연이 50ms 면 50 VU, 200ms 면 200 VU 가 필요하다(급증 1,800/s 면 90·360 VU).
그보다 느려지면 k6 가 `maxVUs` 까지 늘리다가 그마저 모자라면 `dropped_iterations` 로 한계를 알린다.
**이 값은 성능이 아니라 산수에서 나온 값이다.**

---

## 4. 포트폴리오용 케이스 5개

| # | 케이스 | 명령 | 무엇을 판단하나 | 소요 [예상] | 남길 증거 |
| --- | --- | --- | --- | --- | --- |
| 1 | **용량 측정** (무릎 지점) | `scripts/spike-run.sh --profile baseline` | 어느 도착률에서 p99 가 꺾이고 5xx 가 나오는가. 그 지점이 이후 케이스의 기준값이 된다 | 5분 + 드레인 | `summary.json`, Grafana p99·처리량 스크린샷, `env.txt` |
| 2 | **스파이크** | `scripts/spike-run.sh --profile spike` (기본 1.5배) | 급증 30초 구간에서 실패율·지연이 얼마나 튀고, 급증이 끝난 뒤 1분 안에 baseline 지연으로 **회복**하는가 | 2분 30초 + 드레인 | `summary.json`(phase 태그), Grafana 시계열, `consistency.txt` |
| 3 | **소크** | `scripts/spike-run.sh --profile soak` | 30분 동안 지연·메모리·커넥션이 **단조 증가**하는가(누수·풀 고갈·디스크 증가) | 30분 + 드레인 | `summary.json`, Grafana 30분 시계열, `docker stats` 기록 |
| 4 | **소비자 장애** | `scripts/failure-injection.sh` | 처리 도중 소비자가 죽어 재배달됐을 때 정산이 두 번 잡히지도, 빠지지도 않는가 | 부하 + 30초 정지 + 드레인 | `consistency.txt`, `settlement-worker.log`(중복 감지 건수), `env.txt` |
| 5 | **튜닝 비교** | 아래 4-4절 절차 | 같은 부하에서 설정 A/B 중 무엇이 p99 와 드레인 시간을 줄이는가 | 2회 실행 | `summary.json` 2개, 비교표 |

### 4-1. 케이스별로 "무엇이 나오면 성공인가"

- **1 용량**: `dropped_iterations=0` 인 구간 안에서 p99 와 실패율이 꺾이는 지점을 찾는다. 그 지점의 도착률을 `PEAK_RATE` 로 삼는다.
  `dropped_iterations>0` 이면 그 실행은 **발생기 한계**이므로 시스템 성능으로 인용하면 안 된다.
- **2 스파이크**: summary 의 `phase=spike` 구간과 `phase=post_baseline` 구간을 비교한다(두 구간은 같은 지연으로 돌아와야 한다).
  정합성은 급증 중 5xx 로 거절된 요청이 있어도 **201 을 받은 주문에 대해서는** 전부 참이어야 한다.
- **3 소크**: 시작 5분과 마지막 5분의 p99·에러율·컨테이너 메모리를 비교한다. 증가 추세가 있으면 그 자체가 결과다.
- **4 장애**: `processed_event` 중복 0, `처리된 이벤트 수 = 주문 수`, `원장 = 주문 수`, 그리고 worker 로그의
  `이미 처리된 이벤트` 건수(=재배달이 실제로 일어났다는 증거)가 0 이 아닌 것을 함께 본다.
  재배달이 0건이었다면 장애가 소비 시점과 겹치지 않은 것이므로, `--down-after` 를 바꿔 다시 돌린다.
- **5 튜닝**: 두 실행의 `env.txt` 가 **같은 커밋**인지, 다른 항목이 의도한 설정 하나뿐인지 확인한다.

### 4-2. 코드에서 계산되는 상한 — 아웃박스 발행 속도

이 프로젝트에서 처리량을 먼저 묶는 곳은 주문 API 가 아니라 **아웃박스 폴러**다.

- `payrecon.outbox.batch-size=500`, `poll-interval-ms=200`, `@Scheduled(fixedDelay=...)` → 한 주기 = 배치 처리 + 200ms
- `KafkaEventPublisher.publishAll` 은 배치의 `send()` 를 **비동기로 연속해서 걸고**, 돌아온 `CompletableFuture` 를
  **전체 타임아웃 5초 하나**로 기다린다. 폴러는 발행이 끝난 뒤 **성공분만** `UPDATE ... WHERE id IN (...)` 한 번으로
  `PUBLISHED` 로 바꾼다(`OutboxPublisher.publishBatch`). 왕복은 배치당 3회(조회·발행·갱신)이고 건수와 무관하다.
- 따라서 [예상] 발행 처리량 상한 ≈ `500 ÷ (0.2초 + 배치 처리 시간)`. 배치 처리가 50ms 면 **약 2,000건/초**,
  즉시 끝나면 최대 **2,500건/초**. 30,000건 드레인은 [예상] 약 12~15초.

**개선 전후 비교** (같은 조건 `PROFILE=flat`, 1,000/s × 30초 = 30,000건):

| | 개선 전 | 개선 후 |
| --- | --- | --- |
| 배치 크기 / 폴링 주기 | 100 / 1000ms | **500 / 200ms** |
| 발행 방식 | 이벤트마다 `send().get(5s)` 순차 | 배치 비동기 + 전체 타임아웃 1회 |
| 상태 갱신 | 이벤트마다 `save()` 1회 | 성공분 `UPDATE` 1회 + 실패분만 `saveAll` |
| 발행 상한 [예상] | 100건/초 | **2,000~2,500건/초** |
| 30,000건 드레인 [예상] | 약 300초 | **약 12~15초** |

두 값 모두 **설정에서 계산한 상한**이지 측정값이 아니다. 실제 드레인은 브로커·DB·배치 처리 시간에 좌우되므로
`run.log` 의 `드레인 완료: Ns` 로 확인해야 하고, 그 확인이 4-5절 실측 표의 `[측정]` 칸이다.

지키는 것: **발행 전 상태 변경 금지**(발행 성공 → 그 뒤 PUBLISHED. 순서를 뒤집으면 발행 전에 표시된 이벤트가
폴링에서 사라져 유실), **파티션 키 유지**(`aggregateId` = 주문번호, 같은 키 → 같은 파티션 → 순서 유지),
실패분은 `attempt_count`·`last_error` 를 남기고 다음 폴링에서 재시도(한도 넘으면 `DEAD`).
폴러가 겹치는 문제는 인스턴스 안에서는 실행 플래그로 막지만, **인스턴스가 2개 이상이면 같은 이벤트가 두 번 발행될 수
있다**(at-least-once, 소비자 멱등으로 흡수 — 8절의 알려진 한계와 같은 성격).

이 값들은 설정으로 바꿀 수 있다(`payrecon.outbox.batch-size`, `poll-interval-ms`). 4-5절의 flat 실행에서
`OUTBOX_TIMEOUT`(기본 900초) 안에 드레인이 끝나지 않으면 상한을 다시 계산해 본다.

### 4-3. 디스크·시간 [예상]

주문 1건이 만드는 행: `orders` 1 + `outbox_event` 1 + `processed_event` 1 + `ledger_entry` 2 = **5행**.
기본 soak(108만 건)면 약 **540만 행**이다(정산 집계 `settlement` 는 셀러×날짜 수만큼).

| 규모 | 행 수 | 디스크 [예상] |
| --- | --- | --- |
| 9,000건 (`RATE=300`×30s, 정합성 확인용) | 45,000 | 수십 MB |
| 30,000건 (기본 flat: 1,000/s×30s) | 150,000 | 100~200 MB |
| 54,000건 (기본 spike: 급증 1,800/s×30s 포함) | 270,000 | 200~300 MB |
| 1,080,000건 (기본 soak: 600/s×30분) | 5,400,000 | 1~2 GB (outbox payload JSON·인덱스·WAL 포함) |

[예상] soak 은 디스크·드레인 시간이 가장 큰 케이스다. 노트북에서 처음 돌릴 때는
`SOAK_DURATION=5m`(18만 건)으로 한 번 돌려 시간·용량을 잰 뒤 30분으로 늘리는 편이 안전하다.

정확한 값은 [측정 필요]. `outbox_event.payload` 가 행당 가장 크고(이벤트 JSON 사본), 인덱스가 5개 붙는다.

### 4-4. 튜닝 비교 절차 (실행 스크립트 없이)

같은 `PROFILE` 로 설정만 바꿔 두 번 돌리고 표로 비교한다. 스크립트를 만들지 않은 이유: 비교 축이 계속 바뀌므로
"무엇을 바꿨는지"를 사람이 정하는 편이 낫다.

```bash
# A안 (기본 설정)
TEST_ID=tune-A scripts/spike-run.sh --profile flat          # → loadtest-results/tune-A/

# 설정 하나만 바꾼다 (예: 아웃박스 배치 100 → 1000)
#   docker-compose.yml 의 order-api environment 에 한 줄 추가:
#     PAYRECON_OUTBOX_BATCHSIZE: 1000     ← Spring relaxed binding: payrecon.outbox.batch-size
TEST_ID=tune-B scripts/spike-run.sh --profile flat --no-build   # → loadtest-results/tune-B/

# A/B 비교
python3 - <<'PY'
import json
for name in ("tune-A", "tune-B"):
    d = json.load(open(f"loadtest-results/{name}/summary.json"))
    m = d["metrics"]
    p99 = m["http_req_duration"]["values"]["p(99)"]
    created = int(m.get("order_created_total", {}).get("values", {}).get("count", 0))
    dropped = int(m.get("dropped_iterations", {}).get("values", {}).get("count", 0))
    print(f"{name}: p99={p99:.1f}ms 201={created} dropped={dropped}")
PY
```

환경변수는 이미지가 아니라 컨테이너 설정이므로 `--no-build` 로 기동해도 적용된다.
단, 두 실행의 `env.txt` 에서 `git_commit` 이 같고 바뀬 설정이 하나뿐인지 확인한다.

비교 축 후보(한 번에 하나만 바꾼다):

| 축 | 위치 | 기본값 | 확인할 것 |
| --- | --- | --- | --- |
| 아웃박스 배치 크기 | `payrecon.outbox.batch-size` | 500 | 드레인 시간, 발행 중 DB 부하 |
| 아웃박스 폴링 주기 | `payrecon.outbox.poll-interval-ms` | 200 | 발행 지연(주문 커밋 → Kafka) |
| DB 커넥션 풀 | `spring.datasource.hikari.maximum-pool-size` | 10 | 포화 시 p99, 커넥션 대기 |
| Kafka 파티션 | `KAFKA_CFG_NUM_PARTITIONS` | 3 | 병렬 소비 한계(컨슈머 동시성=3 과 맞춰야 한다) |
| 컨슈머 동시성 | `spring.kafka.listener.concurrency` | 3 | 파티션보다 크면 논다 |

표에는 **p99, 처리량(req/s), 실패율, dropped_iterations, 드레인 소요, 정합성 failures** 를 같은 행에 적는다.
드레인 소요는 `run.log` 의 `드레인 완료: Ns` 줄에서 읽는다.

### 4-5. 포트폴리오용 수치 표 (기본값·예상 소요·무엇을 보여 주는지)

이력서·블로그·PR 에 붙일 숫자를 **한 표에서** 읽을 수 있게 정리했다.
[예상] 은 코드·설정에서 계산한 추정, **[측정]** 은 실제로 돌려서 나온 값이다(현재 0건).
측정값을 채울 때는 같은 행에 **4-5-2 의 환경 정보**를 반드시 함께 적는다.

#### 4-5-1. 시나리오별 기본값과 기대치

| 시나리오 | 명령 | 기본 도착률 | 길이 | 총 건수 [예상] | 부하 소요 [예상] | 드레인 [예상] | 무엇을 보여 주는지 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| flat (기본) | `--profile flat` | 1,000/s | 30초 | 30,000건 | 30초 | 30,000 ÷ 발행 상한(4-2절) | **비교의 기준선.** 발행 상한 개선 전/후를 같은 조건으로 재는 실행 |
| baseline | `--profile baseline` | 0 → 1,200/s | 5분 | 180,000건 | 5분 | 180,000 ÷ 발행 상한 | **무릎 지점.** 어느 도착률에서 p99·5xx 가 꺾이는지. 이 값이 spike/soak 의 `PEAK_RATE` 가 된다 |
| spike | `--profile spike` | 600 → 1,800 → 600/s | 2분 30초 | 126,000건 | 2분 30초 | 126,000 ÷ 발행 상한 | **급증과 회복.** 급증 30초의 실패·지연 상승과, 끝난 뒤 1분 안에 baseline 으로 돌아오는지(`phase` 태그 두 구간 비교) |
| soak | `--profile soak` | 600/s | 30분 | 1,080,000건 | 30분 | 1,080,000 ÷ 발행 상한 | **누수·고갈.** 시작 5분 vs 마지막 5분의 p99·메모리·커넥션 추세 |
| 소비자 장애 | `scripts/failure-injection.sh` | flat 과 같음 | 30초 + 30초 정지 | 30,000건 | 약 1분 30초 | 같음 | **정합성.** 재배달돼도 이중 지급 0·유실 0 (`consistency.txt`) |

`총 건수`는 `도착률 × 길이` 산수다(예: flat 1,000×30 = 30,000). `드레인`은 그 건수를 아웃박스 발행 상한으로
나눈 값이라 **코드 상한이 바뀌면 같이 바뀐다**(4-2절이 유일한 출처). 아래 실측 표의 `[측정]` 칸이 채워지기 전까지
이 표의 시간은 전부 [예상] 이다.

같은 표에 측정값을 채울 때의 형식:

| 시나리오 | 기본값 [예상] | 실측 처리량 [측정] | p99 [측정] | 5xx [측정] | dropped_iterations [측정] | 드레인 [측정] | 정합성 [측정] |
| --- | --- | --- | --- | --- | --- | --- | --- |
| flat (개선 전) | 1,000/s × 30s | | | | | | |
| flat (개선 후) | 1,000/s × 30s | | | | | | |

"개선 전/후" 두 줄이 이 표의 핵심이다. 같은 커밋·같은 기계에서 `payrecon.outbox.*` 설정만 바꿔 두 번 돌리고
(4-4절), **드레인 소요**와 **주문 커밋 → Kafka 발행 지연**을 비교한다. 처리량(req/s)만 보면 두 실행이
비슷하게 나오는데(주문 API 는 발행과 무관하게 201 을 준다), 차이는 드레인과 발행 지연에 나타난다.

#### 4-5-2. 측정값과 함께 적는 환경 정보 (한 실행 = 한 행)

| 항목 | 이 실행의 값 [측정] | 왜 필요한가 |
| --- | --- | --- |
| commit (`env.txt` 의 `git_commit`) | | 코드 버전이 다르면 비교가 아니다 |
| 호스트 CPU/메모리 | | 처리량의 1차 변수 |
| Docker VM 할당(코어/메모리) | | macOS·Windows 는 호스트와 다르다 |
| k6 인스턴스 수 | | 1대면 발생기 한계가 먼저 온다(`dropped_iterations`) |
| order-api / settlement-worker 인스턴스 수 | | 스케일아웃 여부 |
| Postgres 설정(`shared_buffers`, `max_connections`, `fsync`) | | 기본값인지 튜닝했는지 |
| Kafka 파티션 수 | | 소비 병렬성 상한 |
| 바꾼 설정(한 번에 하나) | | A/B 비교의 유일한 변수 |

전체 목록과 `env.txt` 자동 수집 항목은 7절에 있다. 이 표는 **인용할 때 같이 적을 최소 세트**다.

---

## 5. 결과 읽는 법

결과는 `loadtest-results/<TEST_ID>/` 에 남는다.

```
loadtest-results/<TEST_ID>/
├── summary.json              k6 전체 지표 (handleSummary)
├── run.log                   스크립트 진행 로그 (드레인 소요 포함)
├── env.txt                   환경 정보 + 이번 실행 파라미터
├── consistency.txt           verify-consistency.sql 출력 (PASS/FAIL 표)
├── meta.json                 프로파일·k6 종료 코드·위반 건수
├── pg/                       원장에서 만든 PG 정산 CSV (정상/대조군)
├── recon-clean-<날짜>.json   정상 대사 응답
├── recon-neg-<날짜>.json     대조군 대사 응답
└── settlement-worker.log     (장애 주입 케이스에서만)
```

`summary.json` 에서 먼저 볼 값:

| 지표 | 의미 | 읽는 법 |
| --- | --- | --- |
| `dropped_iterations` | k6 가 목표 도착률을 못 낸 횟수 | **0이 아니면 이 실행의 지연·실패는 "시스템 한계"가 아니다.** 발생기를 늘리거나 RATE 를 낮춘다 |
| `iterations.count` | 실제로 보낸 요청 수 | 목표(`RATE`×`DURATION`)와 비교 |
| `http_reqs.rate` | 실제 도착률 | 목표 도착률과 다르면 위와 같은 이유 |
| `http_req_failed.rate` | 2xx 아닌 비율 | 5xx 인지 4xx 인지 `order_status_*_total` 로 구분 |
| `order_status_201_total` | 201 건수 | **DB `orders` 건수와 같아야 한다**(6번 검사) |
| `order_status_500_total` 등 | 상태코드별 건수 | 500/503 이면 앱·DB 포화, 429 면 (현재 코드에는 없지만) 제한 |
| `http_req_duration` p95/p99 | 지연 | `phase` 태그로 급증 구간과 회복 구간을 따로 본다 |
| `checks.rate` | `201 Created` + `orderNo` 존재 비율 | 실패 응답이 있으면 자연히 떨어진다 |

`dropped_iterations` 는 **k6 가 스스로 신고하는 발생기 한계**다. 이 값이 0 이 아닌 실행의 p99 를
"이 시스템의 p99"라고 인용하면 틀린 말이 된다. 이 구분이 이 하네스가 `dropped_iterations` 를 요약에
반드시 남기는 이유다.

`thresholds`(`http_req_failed<1%`, `checks>99%`)는 **합격선이 아니라 관찰용**이다. 포화 구간에서는 실패가 정상이고,
스크립트는 k6 종료 코드(99)를 판정에 쓰지 않는다. 다만 `summary.json` 이 없으면(=k6 가 중단됨) 그건 실패로 본다.

---

## 6. 정합성 불변식

`scripts/verify-consistency.sql` 이 한 번에 판정한다. 각 검사는 `PASS`/`FAIL`/`SKIP` 과 실제 수치를 함께 출력하고,
FAIL 이 하나라도 있으면 마지막 `DO` 블록이 예외를 던져 psql 종료 코드가 0이 아니게 된다.

| # | 불변식 | 왜 이게 정합성인가 | 근거 |
| --- | --- | --- | --- |
| 10 | 주문 데이터가 있다 | 0건이면 아래 검사가 전부 `0=0` 으로 통과해 버린다 | — |
| 11 | `orders` 수 = `outbox_event` 수 | 주문과 이벤트가 같은 트랜잭션이면 이 둘은 항상 1:1 이다 | `OrderService.place` |
| 12 | 주문 1건당 아웃박스 정확히 1건(고아·누락 0) | 개수만 같고 서로 다른 주문을 가리킬 수 있다 | `aggregate_id = orderNo` |
| 20 | 아웃박스 `PENDING` = 0 | 드레인 후에도 남아 있으면 정산에 영영 안 들어간 주문이다 | `OutboxPublisher` |
| 21 | 아웃박스 `DEAD` = 0 | 재시도 한도 초과. 자동 복구되지 않는다 | `OutboxEvent.markFailed` |
| 22 | `PUBLISHED` 수 = 전체 | 20·21 과 같은 사실을 다른 각도에서 확인 | — |
| 30 | `processed_event` 중복 0 | 중복 소비는 셀러에게 두 번 지급하는 사고다 | `uk_processed_event_group_event` |
| 31 | 처리된 이벤트 수 = 주문 수 | **유실 없음**을 뜻한다. 장애 주입 케이스의 핵심 | `SettlementService.apply` |
| 32 | 이벤트 1건당 원장 `SALE` 1 + `FEE` 1 | 부분 실패(집계는 됐는데 원장이 없다)를 잡는다 | `uk_ledger_entry_source` |
| 33 | 원장 이벤트가 모두 처리 기록과 연결 | 원장에만 있는 유령 주문 0. `ADJUSTMENT` 는 대사 보정이라 제외 | `ReconciliationService.adjustLedger` |
| 40 | 모든 주문에 `SALE` 1행, 고아 `SALE` 0 | 32 를 주문 쪽에서 다시 본 것 | — |
| 41 | `SALE` 금액·셀러·통화·정산일이 주문과 일치 | 정산일이 틀리면 엉뚱한 날짜에 정산된다 | `settlementDateOf` |
| 42 | `FEE` = `-round(total × fee_rate)` | 수수료 계산식·반올림이 코드와 DB 에서 같아야 대사가 맞는다 | `FeePolicy` |
| 43 | `settlement` 집계 = 원장 합계(gross/fee/net/order_count) | 부분 실패·동시 집계 충돌을 잡는다 | `Settlement.addSale` |
| 44 | `settlement.order_count` 합 = 주문 수 | 집계가 주문을 빠뜨리지 않았는지 | — |
| 50 | 원장 날짜마다 대사 리포트가 `COMPLETED` | 대사가 아예 안 돌았거나 실패한 상태를 구분 | `ReconciliationService.run` |
| 51 | 정상 대사: mismatch 0, discrepancy 0, matched = 원장 주문 수 | 원장과 PG CSV 가 같은 데이터에서 나왔으므로 0 이어야 한다 | `ReconciliationMatcher` |
| 52~54 | **대조군**: 어긋난 1건을 실제로 잡아냈다 | "대사가 항상 0건이라고 답하는" 가짜 통과를 막는다 | 아래 6-2절 |
| 60 | HTTP 201 건수 = `orders` 수 | 201 은 "커밋됐다"는 뜻이다. 커밋된 주문이 DB 에 없으면 그게 유실이다 | `OrderController.place` |

### 6-1. 금액 정합식 (추측하지 않고 코드에서 읽은 것)

```
SALE.amount       = orders.total_amount                     (SettlementService.apply)
FEE.amount        = -round_half_up(orders.total_amount × fee_rate)   (FeePolicy.feeFor)
                    fee_rate 기본 0.033, 원 단위 HALF_UP
settlement.gross_amount = Σ SALE.amount
settlement.fee_amount   = Σ (-FEE.amount)
settlement.net_amount   = gross_amount - fee_amount          (Settlement.addSale: amount - fee 누적)
settlement.order_count  = 그 (seller, 날짜, 통화)의 주문 수
정산일 = (orders.placed_at AT TIME ZONE 'Asia/Seoul')::date   (SettlementService.settlementDateOf)
```

SQL 은 `round(total_amount * :fee_rate)` 를 쓴다. `FeePolicy` 는 `BigDecimal.valueOf(total).multiply(rate).setScale(0, HALF_UP)`
이고 Postgres 의 `round(numeric)` 도 0 에서 먼 쪽으로 반올림하므로 **양수 금액에서 두 식은 같은 값**이다
(`total_amount` 는 항상 양수: 수량 ≥ 1, 단가 ≥ 1,000). 수수료율을 바꾸면 `-v fee_rate=` 로 넘기면 되고,
`scripts/spike-run.sh` 는 `application.yml` 의 `payrecon.settlement.fee-rate` 를 읽어 자동으로 넘긴다.

### 6-2. 대사와 대조군

`settlement-worker` 는 `PG_FILE_DIR`(컨테이너의 `/app/sample-data`, 호스트의 `./sample-data` **읽기 전용** 마운트)에서
`pg_settlement_yyyyMMdd.csv` 를 읽는다(`CsvPgSettlementReader`). 형식은 고정이다.

```
order_no,amount,fee,currency,paid_at
ORD-20261210-A1B2C3D4,19800,653,KRW,2026-12-10T12:00:00Z
```

- UTF-8, 헤더 1줄, 컬럼 5개, 금액은 원 단위 정수, `paid_at` 은 ISO-8601 Instant
- 비교에 쓰는 것은 **`order_no`·`amount`·`currency`** 뿐이다(`fee` 는 비교하지 않는다). `amount` 는 `SALE` 금액, 즉 수수료 차감 **전** 금액
- 대사 기준은 원장의 `SALE` 엔트리다(`foldLedger`). `FEE` 까지 더한 순액과 비교하면 항상 어긋난다

하네스는 원장에서 이 CSV 를 그대로 만들어 `sample-data/` 에 잠깐 넣고, 대사 후 되돌린다(추적 중인
`pg_settlement_20261210.csv` 는 백업 후 복구). 정산일이 여러 개면 날짜마다 만든다(자정을 넘겨 돌린 실행 대응).

**대조군이 필요한 이유**: 정상 CSV 만 넣으면 "불일치 0건"은 대사가 아무것도 안 해도 나오는 답이다.
그래서 한 날짜의 한 줄 금액을 **+1** 해서 다시 대사하고, `recon_discrepancy` 에 `AMOUNT_MISMATCH` 1건이
정확히 그 주문번호로 남는지 확인한다(52~54). 금액 +1 을 쓰는 이유:

- `MISSING_IN_LEDGER` + 1,000원 이하를 쓰면 `CorrectionPolicy` 가 **자동 보정**해 원장에 `ADJUSTMENT` 를 남긴다.
  그러면 이후 원장 검사(32·40·42)가 오염된다.
- `AMOUNT_MISMATCH` 는 `CorrectionPolicy` 가 항상 `MANUAL_REVIEW` 로 두고 원장을 건드리지 않는다.

---

## 7. 측정할 때 반드시 함께 적는 환경 정보

같은 스크립트라도 아래 값이 다르면 결과를 비교할 수 없다. `env.txt` 에 자동으로 남기지만,
블로그·이력서·PR 에 인용할 때는 **표로 함께 적는다**.

| 항목 | 왜 필요한가 | 자동 수집 |
| --- | --- | --- |
| CPU 코어 수 (호스트) | 처리량의 1차 변수 | `host_cpu_cores` |
| 메모리 (호스트) | JVM·Postgres 캐시·k6 | `host_mem_total` |
| Docker VM 할당(코어/메모리) | macOS·Windows 는 VM 안에서 돈다. 호스트 스펙과 다르다 | `docker_cpu`, `docker_mem_bytes` |
| k6 인스턴스 수 | 1대면 1,000/s 부근에서도 발생기가 먼저 막힐 수 있다(`dropped_iterations` 로 드러난다) | `k6_instances` |
| order-api / settlement-worker 인스턴스 수 | 1개씩인지 스케일아웃했는지 | `order_api_instances`, `settlement_worker_instances` |
| Kafka 파티션 수 | 소비 병렬성의 상한(파티션 ≥ 컨슈머 동시성) | `kafka_partitions_order_placed_v1` |
| Postgres 인스턴스 수·설정 | `shared_buffers`, `fsync`, `max_connections` | 수동으로 적는다 |
| 수수료율·커밋 | 금액식과 코드 버전 | `fee_rate`, `git_commit` |
| 컨테이너 리소스 제한 | `docker-compose.yml` 에는 제한이 없다(호스트 전체 사용) | 수동 |

예시 표(값은 채워서 쓴다):

| 항목 | 값 |
| --- | --- |
| 호스트 | (예: Ryzen 7 5800H, 8c/16t, 32GB) |
| Docker VM | (예: 8 CPU / 8GB) |
| k6 | 1대, 같은 호스트 |
| 앱 인스턴스 | order-api 1, settlement-worker 1 |
| Kafka 파티션 | 3 (`KAFKA_CFG_NUM_PARTITIONS`) |
| Postgres | 16-alpine 1대, 기본 설정 |
| commit / 수수료율 | `git_commit=…`, 0.033 |

---

## 8. 이 하네스가 검증하지 않는 것

정직하게 적는다. 아래는 "통과했다"고 말하면 안 되는 항목이다.

| 검증하지 않는 것 | 왜 | 지금 드러나는 방식 |
| --- | --- | --- |
| **클라이언트 멱등키 부재** | `POST /orders` 에 멱등키가 없다. 같은 요청을 두 번 보내면 주문이 두 개 생긴다(설계상 그렇다) | k6 는 재시도하지 않으므로 이 하네스에서는 드러나지 않는다. 정합성 검사는 "들어온 주문"에 대해서만 참이다 |
| **다중 인스턴스 동시 소비** | compose 는 앱을 1개씩 띄운다. `concurrency: 3` 은 파티션 병렬성이지 인스턴스가 아니다 | 2개 이상 띄우면 `DataIntegrityViolationException` 경로(리스너의 ack)가 실제로 도는지 확인해야 한다 |
| **네트워크 파티션** | `docker compose kill` 은 프로세스를 죽인다. 브로커와 연결만 끊는 상황(절반 열린 연결)이 아니다 | Kafka `pause`/`unpause` 나 `iptables` 로는 재현 가능하지만 이 하네스에는 없다 |
| **Kafka 브로커 장애** | 4번 케이스는 소비자만 죽인다 | 브로커를 죽이면 `OutboxPublisher` 가 재시도 후 `DEAD` 로 넘어가는 경로를 볼 수 있다. 별도 케이스로 추가하지 않았다 |
| **대사 다중 인스턴스 경합** | `recon_date` 유니크만 있고 분산 락이 없다 | 워커 2개로 동시에 대사를 돌리면 경합이 나는지 확인하지 않았다 |
| **처리량 절대값** | 환경 의존 | 이 문서의 숫자는 전부 [예상] 또는 [측정 필요] |
| **지연 원인 분석** | k6 summary 는 결과만 준다 | 어디서 느린지는 Grafana·`docker stats`·Postgres 로그로 따로 봐야 한다 |

추가로, `infra/grafana` 의 "아웃박스 미발행 건수" 패널은 **미구현**이다(`payrecon_outbox_pending` 메트릭을
앱이 내보내지 않는다). 미발행 건수는 Grafana 가 아니라 SQL 로 본다:

```bash
docker compose --profile app exec -T postgres \
  psql -U payrecon -d payrecon -c "select status, count(*) from outbox_event group by status"
```

---

## 9. 이 환경에서 한 검증과, 하지 못한 검증

| 항목 | 상태 |
| --- | --- |
| `bash -n` (스크립트 3개) | 통과 |
| `k6 inspect` (4개 프로파일) | 통과 — 시나리오·executor·rate/stages·VU 수가 의도대로 나온다 |
| k6 실제 실행 | **스텁 API 에 대해서만** 실행했다(201/500 응답을 섞은 파이썬 서버). 프로파일 3개 시나리오가 순서대로 돌고 `summary.json`·상태코드 버킷이 남는 것까지 확인. **실제 order-api 에 대해서는 실행하지 않았다** |
| `verify-consistency.sql` 문법 | 실제 PostgreSQL 파서(`pglast`)로 33개 문 파싱 성공 |
| `verify-consistency.sql` 실행 | **하지 못했다.** 이 환경에는 Docker·Postgres 서버가 없다. 컬럼·테이블 이름은 두 마이그레이션 파일과 1:1 로 대조했다(부록) |
| `docker compose --profile app up` | **확인 못 함** — Docker 가 없다 |
| 부하 결과 수치 | **없음** |

---

## 부록: SQL 이 참조하는 테이블·컬럼 대조

`scripts/verify-consistency.sql` 이 쓰는 컬럼을 마이그레이션 파일과 대조한 결과다(자동 추출 + 수동 확인).

| 별칭 | 테이블 (마이그레이션) | 사용한 컬럼 | 확인 |
| --- | --- | --- | --- |
| `o` | `orders` (`V1__order_api_schema.sql`) | `order_no`, `seller_id`, `currency`, `total_amount`, `placed_at` | 일치 |
| `e` | `outbox_event` (같은 파일) | `status`, `aggregate_id`, `attempt_count` | 일치 |
| `p` | `processed_event` (`V1__settlement_schema.sql`) | `consumer_group`, `event_id` | 일치 |
| `s` | `settlement` (같은 파일) | `id`, `seller_id`, `settlement_date`, `currency`, `gross_amount`, `fee_amount`, `net_amount`, `order_count` | 일치 |
| `l`,`f` | `ledger_entry` (같은 파일) | `order_no`, `seller_id`, `entry_type`, `amount`, `currency`, `settlement_date`, `source_event_id` | 일치 |
| `r` | `recon_report` (같은 파일) | `id`, `recon_date`, `status`, `matched_count`, `mismatch_count`, `auto_corrected_count`, `manual_review_count` | 일치 |
| `x` | `recon_discrepancy` (같은 파일) | `report_id`, `order_no`, `discrepancy_type`, `ledger_amount`, `pg_amount` | 일치 |
| `_verify_check` / `_m` / `_recon` | 이 SQL 안에서 만드는 임시 테이블 | 자체 정의 | — |

상태값 문자열도 코드와 맞췄다: `outbox_event.status` = `PENDING`/`PUBLISHED`/`DEAD`(`OutboxStatus`),
`ledger_entry.entry_type` = `SALE`/`FEE`/`REFUND`/`ADJUSTMENT`(`LedgerEntryType`),
`recon_report.status` = `RUNNING`/`COMPLETED`/`FAILED`(`ReconStatus`),
`recon_discrepancy.discrepancy_type` = `AMOUNT_MISMATCH` 등(`DiscrepancyType`).
