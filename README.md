# PayRecon

[![ci](https://github.com/yuuki9/pay-recon/actions/workflows/ci.yml/badge.svg)](https://github.com/yuuki9/pay-recon/actions/workflows/ci.yml)

> **주문이 몰려도 돈이 틀어지지 않는 백엔드**
> 주문 이벤트 → 셀러 일별 정산 → PG 정산 파일 대사까지, 정합성을 코드로 다루는 Kotlin/Spring 프로젝트.

| 항목 | 값 |
| --- | --- |
| 상태 | **빌드·테스트·detekt가 GitHub Actions CI에서 통과** — [실행 48768407718](https://github.com/yuuki9/pay-recon/actions/runs/48768407718) (2026-12-11). 부하·커버리지 측정은 아직 하지 않았다(아래 [측정 상태](#8-측정-상태) 참고) |
| 스택 | Kotlin 1.9.23, Spring Boot 3.3.5, Java 21, PostgreSQL 16, Kafka 3.7(KRaft), k6, Prometheus/Grafana |
| 형태 | Gradle 멀티프로젝트 `order-api` + `settlement-worker` |
| 선행 조건 | JDK 21, Docker, (부하 테스트 시) k6 |

---

## 1. 문제 정의

주문 API는 쉽게 맞는다. 어려운 것은 **주문이 끝난 뒤 돈이 맞는 일**이다. 이 프로젝트가 다루는 다섯 가지 실패 지점은 다음과 같다.

1. **이벤트 유실**: 주문은 DB에 커밋됐는데 Kafka 발행이 실패하면, 주문은 있는데 정산에는 없는 주문이 생긴다. 반대로 발행이 먼저 나가고 DB가 롤백되면, 정산에만 있는 유령 주문이 생긴다.
2. **중복 소비**: Kafka는 at-least-once다. 컨슈머 재시작·리밸런싱·브로커 재전송으로 같은 `OrderPlaced`가 두 번 온다. 그대로 집계하면 셀러에게 정산금이 두 배로 잡힌다.
3. **순서 뒤바뀜**: 파티션이 다르면 이벤트 순서를 보장할 수 없다. 집계가 순서에 의존하면 결과가 실행마다 달라진다.
4. **부분 실패**: 정산 집계는 저장했는데 원장 기록이 실패하면, 정산 금액과 원장 합계가 서로 다른 말을 한다. 이 상태는 아무도 눈치채지 못한 채 쌓인다.
5. **대사 불일치**: 우리 원장과 PG가 준 정산 파일은 언제나 조금 다르다. 문제는 차이가 나는 것 자체가 아니라, **그 차이를 누가 언제 어떻게 처리했는지 남지 않는 것**이다.

정산 도메인의 본질은 "정확히 한 번"을 만드는 것이 아니라, **틀어졌을 때 틀어진 사실을 반드시 발견하고, 누가 손댔는지 남기는 것**이라고 보고 설계했다.

## 2. 왜 정산인가

기존 저장소와 도메인이 겹치지 않게 하려고 골랐다. 이 프로젝트를 시작할 때 확인한 공개 저장소는 다음과 같다.

| 저장소 | 다루는 것 | PayRecon과의 관계 |
| --- | --- | --- |
| `booking-system` | Kafka 비동기 선착순 예약 | Kafka를 다시 쓰지만 목적이 다르다. 예약은 **순간 경쟁**, 정산은 **누적 정합성** |
| `auth-flow` | JWT + OAuth2 인증 | 인증은 이 프로젝트에서 다루지 않는다(의도적 제외) |
| `jpa-optimization` | JPA 조회 최적화 | 조회 성능이 아니라 쓰기 정합성이 주제다 |
| `concurrency-test` | 케이스별 동시성 테스트 | 동시성은 수단으로만 쓰고(유니크 제약·낙관적 락), 주제는 중복 소비 |
| `elk-address-search` | Elasticsearch 주소 검색 | 무관 |
| `geoserver-mcp` | GIS MCP 서버 | 무관 |
| `spring-batch-querydsl` | Spring Batch + Querydsl 페이징 리더 | 배치를 쓰지만 페이징 리더 학습이 목적이고, 여기서는 **대사와 보정 판단**이 목적 |

즉 "이미 있는 기술을 한 번 더"가 아니라, **돈이 걸린 실패 모드**(중복·부분 실패·대사)를 다루는 포트폴리오 조각을 하나 더 만드는 것이 목적이다.

## 3. 아키텍처

```mermaid
flowchart LR
    Client[클라이언트] -->|POST /orders| API[order-api]
    API -->|한 트랜잭션| ORD[(orders)]
    API -->|한 트랜잭션| OBX[(outbox_event)]
    OBX -->|1초 폴링| PUB[OutboxPublisher]
    PUB -->|key = orderNo| KAFKA[[Kafka<br/>order.placed.v1<br/>3 partitions]]
    KAFKA --> LSN[OrderPlacedListener]
    LSN --> SVC[SettlementService]
    SVC -->|멱등키 기록| PE[(processed_event)]
    SVC -->|일별 집계| STL[(settlement)]
    SVC -->|append-only| LED[(ledger_entry)]
    PGCSV[(PG 정산 CSV)] --> RECON[ReconciliationJob<br/>매일 00:10]
    LED --> RECON
    RECON -->|자동 보정 = ADJUSTMENT| LED
    RECON --> RPT[(recon_report<br/>recon_discrepancy)]
```

- **order-api**: 주문을 받고 `OrderPlaced`를 아웃박스에 남긴다. 이벤트 발행은 트랜잭션 밖의 폴러가 맡는다.
- **settlement-worker**: 이벤트를 멱등하게 소비해 일별 셀러 정산을 집계하고 원장에 기록한다. 매일 자정 직후 PG 정산 CSV와 대사해 리포트를 만든다.
- 두 앱은 같은 PostgreSQL을 쓰지만 **테이블 소유권과 Flyway 이력 테이블이 분리**돼 있다(`flyway_order_api`, `flyway_settlement_worker`).

시퀀스 다이어그램, 테이블 정의, 실패 시나리오별 대응은 [docs/architecture.md](docs/architecture.md)에 있다.

## 4. 핵심 설계 결정 3개

| 결정 | 한 줄 요약 | 대안과 버린 이유 | ADR |
| --- | --- | --- | --- |
| **트랜잭셔널 아웃박스** | 주문과 이벤트를 같은 트랜잭션에 쓰고, 발행은 폴러가 한다 | Kafka 직접 발행: 커밋과 발행 사이에 반드시 틀어지는 창이 생긴다 | [0001](docs/adr/0001-transactional-outbox.md) |
| **멱등 소비자** | `(consumer_group, event_id)` 유니크 제약 + 멱등 기록을 정산과 같은 트랜잭션에 | exactly-once 가정: Kafka→DB 구간은 원자적일 수 없다 | [0002](docs/adr/0002-idempotent-consumer.md) |
| **대사 우선** | 대사를 부가 기능이 아니라 1급 도메인으로 두고, 불일치를 자동 보정/수동 확인으로 나눈다 | "정확하면 대사는 필요 없다": 외부 PG와 우리 원장은 구조적으로 어긋난다 | [0003](docs/adr/0003-reconciliation-first.md) |

부수적으로 정한 것들: 금액은 KRW 정수 원 단위 `Long`(통화별 minor unit 확장 여지), Kafka 파티션 키는 `orderNo`(같은 주문의 상태 전이 순서 보장, 집계는 덧셈이라 순서 무관), 정산일은 주문 시각의 한국 날짜.

## 5. 저장소 구조

```
portfolio/payrecon
├── order-api/                    # 주문 API + 아웃박스 폴러
├── settlement-worker/            # 이벤트 소비, 정산 집계, 대사 배치
├── docs/
│   ├── architecture.md           # 컴포넌트·시퀀스·데이터 모델·실패 시나리오
│   ├── adr/                      # 설계 결정 3개
│   ├── roadmap.md                # 3주 플랜과 완료 기준
│   └── interview-notes.md        # 예상 질문 15개와 답변 뼈대
├── infra/                        # prometheus.yml, grafana 프로비저닝·대시보드
├── k6/
│   ├── load-test.js              # 주문 생성 부하 (단계별 VU 램프)
│   └── spike-orders.js           # 도착률 기준 부하 (flat/baseline/spike/soak)
├── scripts/                      # 부하 실행 + 정합성 검증 하네스
│   ├── spike-run.sh              # 빈 DB → 부하 → 드레인 → 대사 → 불변식 판정
│   ├── failure-injection.sh      # 부하 중 소비자 kill → 재기동 → 정합성
│   └── verify-consistency.sql    # 정합성 불변식 (PASS/FAIL + 실제 수치)
├── sample-data/                  # 대사 확인용 PG 정산 CSV 예시
├── docker-compose.yml            # postgres, kafka, prometheus, grafana, 앱 2개
└── Makefile                      # up / down / build / test / detekt / load
```

패키지는 양쪽 모두 `domain / application / infrastructure / api`로 나눈다.
**파일 하나는 300줄을 넘기지 않는다** — 리뷰에서 "비대한 서비스 클래스" 지적을 받지 않기 위한 규칙이고, 지금 모든 소스 파일이 이 안에 있다.

## 6. 실행 방법

### 6-1. 먼저: 빌드

Gradle wrapper가 저장소에 포함돼 있다. JDK 21만 있으면 첫 실행 때 Gradle 8.10을 내려받는다.

```bash
./gradlew build        # 컴파일 + 단위 테스트 + detekt
```

도커가 있으면 Testcontainers 통합 테스트 2개가 `./gradlew build`에 그대로 포함되고, 도커가 없으면 `@Testcontainers(disabledWithoutDocker = true)`로 자동 skip된다.

### 6-2. 로컬 인프라

```bash
cp .env.example .env          # 비밀값은 로컬에서만. .env는 커밋되지 않는다
make up                       # postgres, kafka, prometheus, grafana
```

### 6-3. 앱 실행

```bash
./gradlew :order-api:bootRun            # http://localhost:8081
./gradlew :settlement-worker:bootRun    # http://localhost:8082
```

또는 컨테이너로 한 번에(첫 실행은 이미지 빌드로 오래 걸린다):

```bash
make up-all
```

### 6-4. 주문 한 건 넣어보기

```bash
curl -s -X POST http://localhost:8081/orders \
  -H 'Content-Type: application/json' \
  -d '{"sellerId":7,"customerId":42,"currency":"KRW",
       "lines":[{"productId":1001,"quantity":2,"unitPrice":9900}]}'
```

응답 `201`은 "주문이 커밋됐다"는 뜻이다. 정산 반영은 아웃박스 폴링(기본 200ms, 배치 500건)과 소비를 거친 뒤에 일어난다.

### 6-5. 대사 돌려보기

```bash
# 전날자를 수동으로 대사 (인증 없는 로컬용 엔드포인트)
curl -s -X POST 'http://localhost:8082/admin/recon/2026-12-10'
# 이미 완료된 날짜를 다시 계산하려면
curl -s -X POST 'http://localhost:8082/admin/recon/2026-12-10?force=true'
```

`sample-data/pg_settlement_20261210.csv`에는 일치 1건, 금액 불일치 1건, 원장 누락 2건(소액·고액), PG 중복 1건이 들어 있다. 각 행이 기대하는 분류는 [sample-data/README.md](sample-data/README.md)에 정리했다.

### 6-6. 부하 테스트

```bash
make load                                 # 기존 스크립트 (단계별 VU 램프)
scripts/spike-run.sh --profile flat       # 도착률 1,000/s × 30초(30,000건) + 정합성 검증
scripts/failure-injection.sh              # 부하 중 소비자 장애 주입 + 정합성 검증
```

프로파일(`flat`/`baseline`/`spike`/`soak`), 결과 읽는 법, 정합성 불변식 21개(대조군 포함), 그리고 **이 하네스가 검증하지 않는 것**은
[부하 테스트와 정합성 하네스](docs/load-test.md)에 정리했다. 아직 실행한 측정 결과는 없다.

## 7. 검증 계획

측정 전에 "무엇을 확인하면 이 설계가 맞다고 볼 것인지"를 먼저 정했다. 아래 지표는 **합격선이지 측정값이 아니다**.

| 계층 | 검증 내용 | 수단 | 합격 기준 |
| --- | --- | --- | --- |
| 단위 | 주문과 아웃박스가 같은 호출에서 기록된다 | `OrderServiceTest` (가짜 저장소) | 아웃박스 1건, `aggregateId` = 주문번호 |
| 단위 | 발행 실패가 아웃박스 상태로 남고 스케줄러가 멈추지 않는다 | `OutboxPublisherTest` | `PENDING` 유지, `attemptCount` 증가 |
| 단위 | 같은 이벤트를 두 번 소비해도 정산은 한 번 | `SettlementServiceTest` | `DUPLICATE` 반환, 원장 2줄, `orderCount` 1 |
| 단위 | 금액이 어긋난 PG 행은 불일치로 분류 | `ReconciliationMatcherTest` | `AMOUNT_MISMATCH`, 차액 기록 |
| 단위 | 대사 재실행이 보정 엔트리를 중복 생성하지 않는다 | `ReconciliationServiceTest` | `ADJUSTMENT` 1건 유지 |
| 통합 | 카프카 발행 → 소비 → 정산 집계·원장 → PG CSV 대사가 한 경로로 이어진다 | `OrderPlacedToReconciliationIntegrationTest` (Testcontainers Postgres + EmbeddedKafka) | 일치 1·불일치 3(자동 보정 1·수동 확인 2), 중복 이벤트는 원장 1회 |
| 통합 | DB 유니크 제약이 중복 원장 행을 막고, Flyway·`ddl-auto: validate`가 실제 Postgres에서 통과한다 | `LedgerEntryConstraintIntegrationTest` (Testcontainers Postgres) | `DataIntegrityViolationException`, 컨텍스트 기동 |
| 부하 | 주문 생성 p99와 실패율 | k6 (`k6/load-test.js`) | p99 < 300ms, 실패율 < 1% — **측정 예정** |
| 부하·정합성 | 급증 트래픽 후 주문↔아웃박스↔정산↔원장↔대사가 일치 | `scripts/spike-run.sh` + `scripts/verify-consistency.sql` | 불변식 위반 0건 — **측정 예정** |
| 장애 | Kafka 중단 후 복구 시 이벤트 유실 없음 | 수동 시나리오(문서화 예정) | 미발행 이벤트가 복구 후 모두 발행 |

장애 시나리오를 손으로 재현하는 절차는 로드맵 2주차에 `docs/runbook.md`로 추가한다(아직 없다).

## 8. 측정 상태

| 항목 | 상태 |
| --- | --- |
| 빌드·단위·통합 테스트·detekt | **통과** — GitHub Actions CI [실행 48774777022](https://github.com/yuuki9/pay-recon/actions/runs/48774777022)에서 단위 테스트 22개 + 통합 테스트 2개가 모두 PASSED(SKIPPED 아님, 도커 사용), detekt `maxIssues: 0` 유지. 도커가 없는 로컬 JDK 21 빌드도 통과하며 그때는 통합 2건이 SKIPPED |
| 처리량(TPS), p99 지연, 실패율 | **측정 예정** — k6 스크립트와 임계값만 준비됨 |
| 테스트 커버리지 | **측정 예정** — JaCoCo 미설정 |
| 아웃박스 발행 지연(주문 커밋 → Kafka 도달) | **측정 예정** |
| 대사 1회 소요 시간(원장 건수별) | **측정 예정** |

이 문서 어디에도 측정하지 않은 숫자를 사실처럼 적지 않았다. 숫자가 필요한 문장은 "측정 예정"으로 남겼다.

## 9. 첫 빌드에서 확인한 것 / 남은 것

이 스켈레톤은 처음 작성될 때 컴파일을 돌릴 수 없는 환경이어서, 첫 빌드에서 아래 항목을 순서대로 확인했다.

- [x] `./gradlew build` 성공 (wrapper 8.10, JDK 21)
- [x] `bootJar`가 Kotlin `main` 함수를 자동 탐지 — `mainClass` 지정 없이 실행 가능한 jar 생성
- [x] detekt(`detekt.yml`)가 두 모듈에 적용 — `maxIssues: 0` 유지
- [x] 단위 테스트 22개 통과, 도커가 없으면 Testcontainers 통합 테스트는 `disabledWithoutDocker`로 skip
- [x] GitHub Actions CI 첫 실행 통과 ([run 48768407718](https://github.com/yuuki9/pay-recon/actions/runs/48768407718), build 2분 12초) — 단위 테스트 22개 PASSED, Testcontainers 1건 SKIPPED, detekt 통과
- [x] Flyway 마이그레이션과 JPA 엔티티 매핑이 `ddl-auto: validate`를 통과하는지 — CI의 Testcontainers Postgres에서 컨텍스트가 떠서 확인
- [x] Testcontainers 통합 테스트 2개가 도커 환경에서 통과하는지 — CI [실행 48774777022](https://github.com/yuuki9/pay-recon/actions/runs/48774777022)에서 PASSED
- [ ] `docker compose --profile app up --build`로 두 앱이 뜨는지

## 10. 문서

- [아키텍처와 데이터 모델](docs/architecture.md)
- [실패 처리: 분류 → 재시도 → DLT → 재처리 → 격리](docs/failure-handling.md)
- [부하 테스트와 정합성 하네스](docs/load-test.md)
- [ADR 0001 트랜잭셔널 아웃박스](docs/adr/0001-transactional-outbox.md) · [0002 멱등 소비자](docs/adr/0002-idempotent-consumer.md) · [0003 대사 우선](docs/adr/0003-reconciliation-first.md)
- [3주 로드맵](docs/roadmap.md)
- [면접 예상 질문 15개](docs/interview-notes.md)

## 11. 아직 정하지 않은 것 (판단이 필요)

이 프로젝트는 **가칭**으로 시작했다. 아래는 문서와 코드가 정해주지 않는, 사람이 정할 문제다.

- **이름**: `PayRecon`을 그대로 쓸지. 저장소 이름·패키지(`com.payrecon`)·토픽명이 여기에 묶여 있다.
- **도메인 범위**: 지금은 "이커머스 셀러 정산"이다. 구독·광고·배달 정산으로 바꾸면 셀러/주문 모델과 PG 파일 형식이 달라진다.
- **규모 가정**: 1일 주문 수, 셀러 수, PG 종류 수를 정하면 배치 분할(셀러 샤딩)과 파티션 수가 정해진다. 지금 값(파티션 3, 배치 100건, TTL 7일)은 예시일 뿐이다.
- **수수료 정책**: 코드는 3.3% HALF_UP 반올림을 예시로 쓴다. 실제 계약의 반올림 방향과 부가세 처리는 확인이 필요하다.
