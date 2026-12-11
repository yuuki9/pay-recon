#!/usr/bin/env bash
#
# 장애 주입 케이스: 부하 중 소비자(settlement-worker)를 죽였다가 살린다.
#
#   앱 기동 → k6 백그라운드 실행 → --down-after 초 뒤 settlement-worker 를 SIGKILL
#   → --down-for 초 뒤 재기동 → k6 종료 대기 → 아웃박스 드레인 → PG CSV 생성·대사
#   → 정합성 검증
#
# 이 케이스가 답하는 질문:
#   "컨슈머가 처리 도중에 죽어 오프셋을 커밋하지 못한 이벤트가 재배달됐을 때,
#    정산이 두 번 잡히지도, 한 번도 빠지지도 않는가."
#   → processed_event 중복 0, 처리 이벤트 수 = 주문 수, 원장 = 주문 수 로 확인한다(3·4번 검사).
#
# 컨슈머가 죽은 동안 order-api 는 계속 발행한다. Kafka 가 보관하고, 재기동한 컨슈머가
# 커밋된 오프셋부터 다시 읽는다. 그래서 "정지 구간의 이벤트 유실"은 Kafka 보관 정책에 달려 있고,
# 이 하네스는 그 구간을 30초로 짧게 둔다(기본 보관 7일과는 무관한 범위).
#
# 이 스크립트는 실행해 본 결과가 아직 없다.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib/harness.sh
source "$SCRIPT_DIR/lib/harness.sh"
# shellcheck source=lib/evidence.sh
source "$SCRIPT_DIR/lib/evidence.sh"
cd "$HARNESS_ROOT"

PROFILE="${PROFILE:-flat}"
KEEP_DATA=0
BUILD=1
DOWN_AFTER="${DOWN_AFTER:-10}"
DOWN_FOR="${DOWN_FOR:-30}"
TARGET="${TARGET:-settlement-worker}"
OUTBOX_TIMEOUT="${OUTBOX_TIMEOUT:-900}"

usage() {
  cat <<'EOF'
사용: scripts/failure-injection.sh [옵션]

옵션
  --profile flat|baseline|spike|soak  부하 프로파일 (기본 flat: 1,000/s × 30s = 30,000건)
  --down-after 초                     k6 시작 후 소비자를 죽일 시점 (기본 10)
  --down-for 초                       소비자를 죽여 둘 시간 (기본 30)
  --target 서비스명                   죽일 서비스 (기본 settlement-worker)
  --keep-data                         기존 볼륨·DB 유지
  --no-build                          이미지 재빌드 없이 기동
  -h, --help

환경 변수는 k6 로 그대로 전달된다(RATE, DURATION, PEAK_RATE ...).
주의: 컨슈머가 죽으면 Kafka 그룹은 session.timeout.ms(Spring 기본 45초)까지
      그 멤버를 살아 있다고 본다. 재기동 후 리밸런싱에 최대 그만큼 걸릴 수 있다.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --profile)
      [[ $# -ge 2 ]] || die "--profile 값이 필요하다."
      PROFILE="$2"
      shift 2
      ;;
    --profile=*) PROFILE="${1#*=}"; shift ;;
    --down-after)
      [[ $# -ge 2 ]] || die "--down-after 값이 필요하다."
      DOWN_AFTER="$2"
      shift 2
      ;;
    --down-for)
      [[ $# -ge 2 ]] || die "--down-for 값이 필요하다."
      DOWN_FOR="$2"
      shift 2
      ;;
    --target)
      [[ $# -ge 2 ]] || die "--target 값이 필요하다."
      TARGET="$2"
      shift 2
      ;;
    --keep-data) KEEP_DATA=1; shift ;;
    --no-build) BUILD=0; shift ;;
    -h | --help) usage; exit 0 ;;
    *) die "알 수 없는 인자: $1 (--help 참고)" ;;
  esac
done

case "$PROFILE" in
  flat | default | baseline | spike | soak) ;;
  *) die "PROFILE=$PROFILE 은 지원하지 않는다. flat|baseline|spike|soak 중 하나." ;;
esac
[[ "$DOWN_AFTER" =~ ^[0-9]+$ && "$DOWN_FOR" =~ ^[0-9]+$ ]] || die "--down-after/--down-for 는 초 단위 정수여야 한다."

harness_prereqs
harness_init_results "failover-${TARGET}"
trap 'harness_cleanup' EXIT

harness_capture_env "$HARNESS_OUT/env.txt"
printf 'failure_target=%s\nfailure_down_after_s=%s\nfailure_down_for_s=%s\n' "$TARGET" "$DOWN_AFTER" "$DOWN_FOR" >>"$HARNESS_OUT/env.txt"

harness_compose_up
harness_read_db_env
harness_wait_platform
harness_capture_kafka "$HARNESS_OUT/env.txt"

# ── 부하를 백그라운드로 시작하고, 정해진 시점에 소비자를 죽인다 ────────────
log "k6 백그라운드 시작 (PROFILE=$PROFILE) → ${DOWN_AFTER}s 뒤 ${TARGET} kill"
harness_build_k6_args
set +e
"${HARNESS_K6_ARGS[@]}" >"$HARNESS_OUT/k6.out" 2>&1 &
K6_PID=$!
set -e

sleep "$DOWN_AFTER"
ORDERS_AT_KILL="$(harness_sql -c 'select count(*) from orders' | tr -d '[:space:]')"
OUTBOX_AT_KILL="$(harness_outbox_state)"
log "장애 주입: docker compose kill $TARGET (이 시점 orders=$ORDERS_AT_KILL, outbox=$OUTBOX_AT_KILL)"
"${COMPOSE[@]}" kill "$TARGET" || warn "$TARGET kill 실패 — 이미 내려가 있었는지 확인"

log "${DOWN_FOR}s 동안 소비자 없이 부하가 계속된다(주문은 쌓이고 정산은 밀린다)."
sleep "$DOWN_FOR"
OUTBOX_WHILE_DOWN="$(harness_outbox_state)"
PENDING_WHILE_DOWN="$(harness_sql -c "select count(*) from outbox_event where status = 'PENDING'" | tr -d '[:space:]')"
log "재기동: docker compose start $TARGET (정지 중 outbox=$OUTBOX_WHILE_DOWN, PENDING=$PENDING_WHILE_DOWN)"
"${COMPOSE[@]}" start "$TARGET" || die "$TARGET 재기동 실패. docker compose --profile app logs $TARGET 확인."
harness_wait_http "$SETTLEMENT_URL/actuator/health" "$TARGET" 180 \
  || die "$TARGET 가 재기동 후 healthy 가 되지 않았다."
log "재기동 완료. k6 종료 대기"
log "  재기동 직후 PENDING=$(harness_sql -c "select count(*) from outbox_event where status = 'PENDING'" | tr -d '[:space:]')"

set +e
wait "$K6_PID"
K6_EXIT=$?
set -e
harness_check_k6_summary
log "k6 종료 코드 $K6_EXIT — 임계값 위반은 이 판정에 쓰지 않는다."

# ── 재기동 후 로그: at-least-once 재배달이 실제로 일어났는지 확인 ──────────
"${COMPOSE[@]}" logs --tail=4000 "$TARGET" >"$HARNESS_OUT/${TARGET}.log" 2>&1 || true
REDELIVERED="$(grep -c '이미 처리된 이벤트' "$HARNESS_OUT/${TARGET}.log" 2>/dev/null || true)"
CONFLICT="$(grep -c '동시 중복 소비로 유니크 제약 위반' "$HARNESS_OUT/${TARGET}.log" 2>/dev/null || true)"
DESER_FAIL="$(grep -c '역직렬화 실패' "$HARNESS_OUT/${TARGET}.log" 2>/dev/null || true)"
log "재기동 후 로그: 중복 감지(건너뜀)=${REDELIVERED:-0}, 유니크 제약 충돌=${CONFLICT:-0}, 역직렬화 실패=${DESER_FAIL:-0}"
printf 'redelivered_duplicates=%s\nunique_conflicts=%s\ndeserialize_failures=%s\n' \
  "${REDELIVERED:-0}" "${CONFLICT:-0}" "${DESER_FAIL:-0}" >>"$HARNESS_OUT/env.txt"

# ── 드레인 + 대사 + 검증 ───────────────────────────────────────────────────
if ! harness_drain_outbox "$OUTBOX_TIMEOUT"; then
  warn "드레인 미완료 상태로 검증을 계속한다(2번 검사가 FAIL 로 남는다)."
fi

DATES="$(harness_ledger_dates)"
[[ -n "$DATES" ]] || die "원장에 SALE 엔트리가 없다. 부하가 전혀 성공하지 못했다."

for day in $DATES; do
  csv="$HARNESS_OUT/pg/pg_settlement_${day//-/}.csv"
  harness_gen_pg_csv "$day" "$csv"
  expected="$(harness_order_count_on "$day")"
  harness_stage_csv "$csv" "$day" >/dev/null
  printf '%s' "$(harness_recon "$day")" >"$HARNESS_OUT/recon-clean-${day}.json"
  matched="$(harness_json_field "$HARNESS_OUT/recon-clean-${day}.json" matchedCount)"
  mismatch="$(harness_json_field "$HARNESS_OUT/recon-clean-${day}.json" mismatchCount)"
  if [[ "$matched" == "$expected" && "$mismatch" == "0" ]]; then
    log "  [OK] $day 대사: matched=$matched mismatch=0"
  else
    warn "$day 대사 불일치: matched=$matched(기대 $expected) mismatch=$mismatch"
  fi
done

if (( KEEP_DATA )); then
  HTTP_FOR_CHECK=-1
else
  HTTP_FOR_CHECK="$(harness_http_201)"
fi
harness_verify "" "" "$HTTP_FOR_CHECK"

harness_print_result "$PROFILE + ${TARGET} 장애 주입"
if [[ "${HARNESS_FAILURES}" == "0" ]]; then
  log "판정: PASS — 소비자 재기동 후에도 중복·유실 없이 원장과 주문이 일치한다."
  exit 0
fi
log "판정: FAIL — $HARNESS_OUT/consistency.txt 의 FAIL 행을 확인하라."
exit 1
