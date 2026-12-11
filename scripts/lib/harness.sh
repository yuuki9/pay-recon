#!/usr/bin/env bash
# scripts/spike-run.sh, scripts/failure-injection.sh 가 source 하는 공용 함수 모음.
# 직접 실행하지 않는다. set -euo pipefail 은 호출 스크립트가 건다.
#
# 이 스크립트들이 하는 일은 "실행 + 증거 수집"이고, 판정은 scripts/verify-consistency.sql 이 한다.
# 그래서 실패했을 때 "무엇이 남았는지"를 최대한 출력하고 종료한다.

HARNESS_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE=(docker compose --profile app)
K6_BIN="${K6_BIN:-k6}"
SETTLEMENT_URL="${SETTLEMENT_URL:-http://localhost:8082}"
BASE_URL="${BASE_URL:-http://localhost:8081}"
FEE_RATE="${FEE_RATE:-0.033}"
HARNESS_LOG=""
HARNESS_OUT=""
HARNESS_STAGED=()
HARNESS_K6_ARGS=()
K6_EXIT=0
HARNESS_FAILURES=""

log() {
  local line
  line="[$(date '+%H:%M:%S')] $*"
  printf '%s\n' "$line"
  if [[ -n "$HARNESS_LOG" ]]; then printf '%s\n' "$line" >>"$HARNESS_LOG"; fi
  return 0
}

warn() {
  local line
  line="[$(date '+%H:%M:%S')] 경고: $*"
  printf '%s\n' "$line" >&2
  if [[ -n "$HARNESS_LOG" ]]; then printf '%s\n' "$line" >>"$HARNESS_LOG"; fi
  return 0
}

die() {
  local line
  line="[$(date '+%H:%M:%S')] 실패: $*"
  printf '%s\n' "$line" >&2
  if [[ -n "$HARNESS_LOG" ]]; then printf '%s\n' "$line" >>"$HARNESS_LOG"; fi
  exit 1
}

harness_usage_header() {
  cat <<'EOF'
전제: Docker Desktop(데몬 실행 중), k6(k6 --version), curl, python3.
      앱 이미지를 빌드하므로 첫 실행은 수 분 걸린다.
EOF
}

harness_prereqs() {
  command -v docker >/dev/null 2>&1 || die "docker 가 없다. Docker Desktop 을 설치·실행한 뒤 다시 실행하라."
  docker info >/dev/null 2>&1 || die "docker 데몬이 응답하지 않는다. Docker Desktop 이 실행 중인지 확인하라."
  docker compose version >/dev/null 2>&1 || die "docker compose(v2)를 쓸 수 없다."
  command -v "$K6_BIN" >/dev/null 2>&1 || die "k6 가 없다. 설치하거나 K6_BIN=/path/to/k6 로 지정하라."
  command -v curl >/dev/null 2>&1 || die "curl 이 없다."
  command -v python3 >/dev/null 2>&1 || die "python3 가 없다(k6 summary.json 파싱에 쓴다)."
  [[ -f "$HARNESS_ROOT/docker-compose.yml" ]] || die "docker-compose.yml 을 찾지 못했다: $HARNESS_ROOT"
  # application.yml 의 수수료율을 읽어 SQL 검증식에 넘긴다. 읽지 못하면 기본값 0.033.
  local configured
  configured="$(grep -E '^[[:space:]]*fee-rate:' "$HARNESS_ROOT/settlement-worker/src/main/resources/application.yml" 2>/dev/null \
    | head -n1 | sed -E 's/.*fee-rate:[[:space:]]*"?([0-9.]+)"?.*/\1/' || true)"
  if [[ "$configured" =~ ^[0-9]+(\.[0-9]+)?$ ]]; then FEE_RATE="$configured"; fi
}

harness_cleanup() {
  local item dst backup
  if [[ ${#HARNESS_STAGED[@]} -gt 0 ]]; then
    for item in "${HARNESS_STAGED[@]}"; do
      dst="${item%%|*}"
      backup="${item#*|}"
      if [[ -n "$backup" && -f "$backup" ]]; then
        cp "$backup" "$dst"
      else
        rm -f "$dst"
      fi
    done
    HARNESS_STAGED=()
    log "sample-data/ 에 임시로 넣은 PG CSV 를 원상복구했다(생성본은 $HARNESS_OUT/pg 에 남아 있다)."
  fi
}

harness_compose_up() {
  if (( KEEP_DATA )); then
    log "--keep-data: 기존 볼륨과 데이터를 유지한다(빈 DB 에서 시작하지 않는다)."
  else
    log "빈 DB 에서 시작한다: docker compose --profile app down -v --remove-orphans"
    "${COMPOSE[@]}" down -v --remove-orphans
  fi
  if (( BUILD )); then
    log "컨테이너 기동 + 이미지 빌드(첫 실행은 오래 걸린다)"
    "${COMPOSE[@]}" up -d --build
  else
    log "컨테이너 기동(이미지 재사용)"
    "${COMPOSE[@]}" up -d
  fi
}

harness_container_id() {  # $1 = compose 서비스명
  "${COMPOSE[@]}" ps -q "$1" 2>/dev/null | head -n1
}

harness_wait_container_healthy() {  # $1=서비스명 $2=타임아웃(초)
  local service="$1" timeout="${2:-240}" start=$SECONDS id status
  while (( SECONDS - start < timeout )); do
    id="$(harness_container_id "$service")"
    if [[ -n "$id" ]]; then
      status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$id" 2>/dev/null || echo missing)"
      case "$status" in
        healthy) return 0 ;;
        exited | dead | missing) warn "$service 상태=$status" ;;
      esac
    fi
    sleep 3
  done
  return 1
}

harness_wait_http() {  # $1=url $2=이름 $3=타임아웃(초)
  local url="$1" name="$2" timeout="${3:-300}" start=$SECONDS
  while (( SECONDS - start < timeout )); do
    if curl -fsS -m 3 "$url" >/dev/null 2>&1; then return 0; fi
    sleep 3
  done
  return 1
}

harness_wait_platform() {
  log "postgres / kafka health 대기"
  harness_wait_container_healthy postgres 180 || die "postgres 가 healthy 가 되지 않았다. docker compose logs postgres 확인."
  harness_wait_container_healthy kafka 300 || die "kafka 가 healthy 가 되지 않았다. docker compose logs kafka 확인."
  log "order-api 준비 대기 ($BASE_URL/actuator/health)"
  harness_wait_http "$BASE_URL/actuator/health" order-api 300 \
    || die "order-api 가 뜨지 않았다. docker compose --profile app logs order-api 확인."
  log "settlement-worker 준비 대기 ($SETTLEMENT_URL/actuator/health)"
  harness_wait_http "$SETTLEMENT_URL/actuator/health" settlement-worker 300 \
    || die "settlement-worker 가 뜨지 않았다. docker compose --profile app logs settlement-worker 확인."
}

harness_read_db_env() {
  DB_USER="$("${COMPOSE[@]}" exec -T postgres printenv POSTGRES_USER 2>/dev/null | tr -d '\r' || true)"
  DB_NAME="$("${COMPOSE[@]}" exec -T postgres printenv POSTGRES_DB 2>/dev/null | tr -d '\r' || true)"
  [[ -n "$DB_USER" && -n "$DB_NAME" ]] || die "postgres 컨테이너에서 DB 이름/사용자를 읽지 못했다."
  log "DB: user=$DB_USER db=$DB_NAME"
}

harness_sql() {  # psql -tA (한 줄 결과)
  "${COMPOSE[@]}" exec -T postgres psql -X -q -v ON_ERROR_STOP=1 -U "$DB_USER" -d "$DB_NAME" -tA "$@"
}

harness_sql_csv() {  # psql -tA -F',' (CSV 생성용)
  "${COMPOSE[@]}" exec -T postgres psql -X -q -v ON_ERROR_STOP=1 -U "$DB_USER" -d "$DB_NAME" -tA -F',' "$@"
}

harness_sql_file() {  # $1=파일, 나머지는 psql 인자
  local file="$1"
  shift
  "${COMPOSE[@]}" exec -T postgres psql -X -v ON_ERROR_STOP=1 -U "$DB_USER" -d "$DB_NAME" "$@" -f - <"$file"
}

harness_outbox_state() {
  harness_sql -c "select status || '=' || count(*) from outbox_event group by status order by status" | tr '\n' ' '
}

harness_drain_outbox() {  # $1=타임아웃(초)
  local timeout="${1:-900}" start=$SECONDS pending i=0
  log "아웃박스 드레인 대기(최대 ${timeout}s): status='PENDING' 이 0이 될 때까지"
  while (( SECONDS - start < timeout )); do
    pending="$(harness_sql -c "select count(*) from outbox_event where status = 'PENDING'" 2>/dev/null | tr -d '[:space:]' || true)"
    if [[ -z "$pending" ]]; then
      warn "PENDING 조회 실패 — 5초 뒤 다시 시도"
      sleep 5
      continue
    fi
    if (( pending == 0 )); then
      log "드레인 완료: $((${SECONDS} - start))s, $(harness_outbox_state)"
      return 0
    fi
    if (( i % 3 == 0 )); then
      log "  PENDING=${pending} ($((${SECONDS} - start))s 경과) — 폴러 1배치=100건, 1초 주기 기준"
    fi
    i=$((i + 1))
    sleep 5
  done
  warn "드레인 타임아웃(${timeout}s). 남은 상태: $(harness_outbox_state 2>/dev/null || echo unknown)"
  return 1
}

harness_ledger_dates() {
  harness_sql -c "select settlement_date from ledger_entry where entry_type = 'SALE' group by settlement_date order by settlement_date"
}

harness_order_count_on() {  # $1 = 정산일
  harness_sql -c "select count(distinct order_no) from ledger_entry where entry_type = 'SALE' and settlement_date = date '$1'" | tr -d '[:space:]'
}

# 원장의 SALE 엔트리에서 PG 정산 CSV 를 만든다.
# 형식은 CsvPgSettlementReader 가 읽는 고정 형식과 같다:
#   order_no,amount,fee,currency,paid_at   (UTF-8, 헤더 1줄, 금액은 원 단위 정수)
# 컬럼 수가 정확히 5개여야 하고, 값에 쉼표가 없어야 한다(주문번호는 ORD-날짜-8자).
harness_gen_pg_csv() {  # $1=정산일 $2=출력 파일
  local day="$1" out="$2"
  {
    printf 'order_no,amount,fee,currency,paid_at\n'
    harness_sql_csv -c "select s.order_no,
       s.amount,
       coalesce(-f.amount, 0),
       s.currency,
       to_char(s.occurred_at at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"')
     from ledger_entry s
     left join ledger_entry f
       on f.source_event_id = s.source_event_id and f.entry_type = 'FEE'
     where s.entry_type = 'SALE' and s.settlement_date = date '${day}'
     order by s.id"
  } >"$out"
}

harness_stage_csv() {  # $1=원본 파일 $2=정산일 → sample-data/ 로 복사(기존 파일은 백업)
  local src="$1" day="$2" name dst backup=""
  name="pg_settlement_${day//-/}.csv"
  dst="$HARNESS_ROOT/sample-data/$name"
  backup="$HARNESS_OUT/backup-$name"
  if [[ -f "$dst" ]]; then cp "$dst" "$backup"; else backup=""; fi
  cp "$src" "$dst"
  HARNESS_STAGED+=("${dst}|${backup}")
  printf '%s\n' "$dst"
}

# settlement-worker 는 ./sample-data 를 /app/sample-data 에 read-only 로 마운트해 읽는다.
# 그래서 PG CSV 는 저장소의 sample-data/ 에 잠깐 두었다가 harness_cleanup 에서 되돌린다.
harness_recon() {  # $1=정산일 $2=force(기본 true)
  local day="$1" force="${2:-true}"
  curl -sS -m 180 -X POST "${SETTLEMENT_URL}/admin/recon/${day}?force=${force}"
}

harness_json_field() {  # $1=JSON 파일 $2=필드
  python3 -c 'import json,sys
try:
    data = json.load(open(sys.argv[1]))
except Exception:
    print("")
    sys.exit(0)
print(data.get(sys.argv[2], ""))' "$1" "$2"
}

