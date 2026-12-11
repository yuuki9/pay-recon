#!/usr/bin/env bash
#
# 원클릭 부하·정합성 하네스.
#
#   docker compose down -v (빈 DB) → 앱 기동 → k6 → 아웃박스 드레인 대기
#   → 원장에서 PG 정산 CSV 생성 → 대사 실행(정상 + 일부러 어긋나게 한 대조군)
#   → scripts/verify-consistency.sql 로 불변식 판정
#
# 종료 코드: 정합성 위반이 하나라도 있으면 0이 아니다.
# k6 임계값 위반(포화 시 정상)은 종료 코드에 반영하지 않는다.
#
# 이 스크립트는 실행해 본 결과가 아직 없다. 도커·k6 가 있는 환경에서 직접 돌려야 한다.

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
OUTBOX_TIMEOUT="${OUTBOX_TIMEOUT:-900}"
RECON_DATE="${RECON_DATE:-}"

usage() {
  cat <<'EOF'
사용: scripts/spike-run.sh [옵션]

옵션
  --profile flat|baseline|spike|soak  k6 프로파일 (기본 flat: 1,000/s × 30s = 30,000건)
  --keep-data                         기존 볼륨·DB 를 지우지 않고 이어서 측정
  --no-build                          이미지 재빌드 없이 기존 이미지로 기동
  -h, --help                          이 도움말

환경 변수 (k6 로 그대로 전달)
  RATE, DURATION, PEAK_RATE, BASELINE_MINUTES, BASE_RATE, SPIKE_DURATION,
  SOAK_DURATION, SELLERS, PRE_ALLOCATED_VUS, MAX_VUS, BASE_URL
  OUTBOX_TIMEOUT   아웃박스 드레인 최대 대기(초, 기본 900)
  RECON_DATE       대사할 날짜를 지정(기본: 원장에 있는 모든 정산일)
  FEE_RATE         금액 검증식에 쓸 수수료율(기본: application.yml 값)

예
  scripts/spike-run.sh --profile baseline
  RATE=5000 DURATION=30s scripts/spike-run.sh --profile flat
  scripts/spike-run.sh --profile spike --keep-data
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --profile)
      [[ $# -ge 2 ]] || die "--profile 값이 필요하다."
      PROFILE="$2"
      shift 2
      ;;
    --profile=*)
      PROFILE="${1#*=}"
      shift
      ;;
    --keep-data)
      KEEP_DATA=1
      shift
      ;;
    --no-build)
      BUILD=0
      shift
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    *)
      die "알 수 없는 인자: $1 (--help 참고)"
      ;;
  esac
done

case "$PROFILE" in
  flat | default | baseline | spike | soak) ;;
  *) die "PROFILE=$PROFILE 은 지원하지 않는다. flat|baseline|spike|soak 중 하나." ;;
esac

harness_prereqs
harness_init_results "$PROFILE"
trap 'harness_cleanup' EXIT

log "프로파일: $PROFILE / 수수료율 검증식: $FEE_RATE"
harness_capture_env "$HARNESS_OUT/env.txt"
harness_compose_up
harness_read_db_env
harness_wait_platform
harness_capture_kafka "$HARNESS_OUT/env.txt"

# ── 부하 ───────────────────────────────────────────────────────────────────
log "k6 시작 (PROFILE=$PROFILE, TEST_ID=$TEST_ID)"
harness_build_k6_args
set +e
"${HARNESS_K6_ARGS[@]}" 2>&1 | tee "$HARNESS_OUT/k6.out"
K6_EXIT=${PIPESTATUS[0]}
set -e
harness_check_k6_summary
log "k6 종료 코드 $K6_EXIT — 임계값 위반은 포화 구간에서 정상이고 이 하네스의 판정 기준이 아니다."

ORDERS_AFTER_LOAD="$(harness_sql -c 'select count(*) from orders' | tr -d '[:space:]')"
HTTP_201="$(harness_http_201)"
log "부하 직후: orders=$ORDERS_AFTER_LOAD, k6 201=$HTTP_201, dropped_iterations=$(harness_dropped), outbox=$(harness_outbox_state)"
# 발행 상한은 코드에서 나온 값이다: payrecon.outbox.batch-size(100) × poll-interval(1초), 순차 발행.
if [[ "$ORDERS_AFTER_LOAD" =~ ^[0-9]+$ ]] && (( ORDERS_AFTER_LOAD > 0 )); then
  log "발행 상한(배치 100 / 1초 주기) 기준 예상 드레인 약 $((ORDERS_AFTER_LOAD / 100))s — 기본 타임아웃 ${OUTBOX_TIMEOUT}s"
fi

# ── 아웃박스 드레인 ────────────────────────────────────────────────────────
if ! harness_drain_outbox "$OUTBOX_TIMEOUT"; then
  warn "드레인을 끝내지 못한 상태로 검증을 계속한다. 그러면 2번(전량 발행) 검사가 FAIL 로 남는다."
  warn "미발행 건수: $(harness_sql -c "select count(*) from outbox_event where status = 'PENDING'")"
fi

# ── PG 정산 CSV 생성 + 대사 ────────────────────────────────────────────────
if [[ -n "$RECON_DATE" ]]; then
  DATES="$RECON_DATE"
else
  DATES="$(harness_ledger_dates)"
fi
[[ -n "$DATES" ]] || die "원장에 SALE 엔트리가 없다. 부하가 전혀 성공하지 못했다(k6 201=$HTTP_201). outbox/로그를 확인하라."

CLEAN_FAIL=0
for day in $DATES; do
  csv="$HARNESS_OUT/pg/pg_settlement_${day//-/}.csv"
  harness_gen_pg_csv "$day" "$csv"
  rows=$(( $(wc -l <"$csv") - 1 ))
  expected="$(harness_order_count_on "$day")"
  if [[ "$rows" != "$expected" ]]; then
    warn "$day: PG CSV 행 수($rows) ≠ 원장 주문 수($expected). 원장의 FEE 행 중복/누락 가능성."
    CLEAN_FAIL=1
  fi
  harness_stage_csv "$csv" "$day" >/dev/null
  printf '%s' "$(harness_recon "$day")" >"$HARNESS_OUT/recon-clean-${day}.json"
  matched="$(harness_json_field "$HARNESS_OUT/recon-clean-${day}.json" matchedCount)"
  mismatch="$(harness_json_field "$HARNESS_OUT/recon-clean-${day}.json" mismatchCount)"
  if [[ "$matched" == "$expected" && "$mismatch" == "0" ]]; then
    log "  [OK] $day 대사: matched=$matched mismatch=0 (PG 행 $rows)"
  else
    warn "$day 대사 불일치: matched=$matched(기대 $expected) mismatch=$mismatch — recon-clean-$day.json 확인"
    CLEAN_FAIL=1
  fi
done

# ── 대조군: 일부러 한 건을 어긋나게 한 CSV 가 실제로 잡히는가 ──────────────
# "대사가 항상 0건이라고 답하는" 가짜 통과를 막기 위한 검사다.
# 금액을 +1 하면 AMOUNT_MISMATCH 이고 CorrectionPolicy 가 자동 보정하지 않는다(수동 확인).
# MISSING_IN_LEDGER + 1,000원 이하를 쓰면 자동 보정이 원장에 ADJUSTMENT 를 남겨 이후 검사가 오염된다.
NEG_DATE=""
NEG_ORDER=""
NEG_EXPECTED=""
if [[ ${CLEAN_FAIL} -eq 0 ]]; then
  NEG_DATE="$(harness_sql -c "select settlement_date from ledger_entry where entry_type = 'SALE' group by settlement_date order by count(*) desc, settlement_date desc limit 1" | tr -d '[:space:]')"
  NEG_ROW="$(harness_sql -c "select order_no || '|' || amount from ledger_entry where entry_type = 'SALE' and settlement_date = date '${NEG_DATE}' order by id limit 1" | tr -d '[:space:]')"
  NEG_ORDER="${NEG_ROW%%|*}"
  NEG_EXPECTED="$(harness_order_count_on "$NEG_DATE")"
  clean_csv="$HARNESS_OUT/pg/pg_settlement_${NEG_DATE//-/}.csv"
  neg_csv="$HARNESS_OUT/pg/neg-${NEG_DATE}.csv"
  awk -F, -v ord="$NEG_ORDER" 'BEGIN{OFS=","} NR==1{print; next} $1==ord{$2=$2+1} {print}' \
    "$clean_csv" >"$neg_csv"
  log "대조군: $NEG_DATE 의 $NEG_ORDER 금액을 +1 해서 대사를 돌린다 (기대: matched=$((NEG_EXPECTED - 1)), mismatch=1)"
  harness_stage_csv "$neg_csv" "$NEG_DATE" >/dev/null
  printf '%s' "$(harness_recon "$NEG_DATE")" >"$HARNESS_OUT/recon-neg-${NEG_DATE}.json"
  neg_matched="$(harness_json_field "$HARNESS_OUT/recon-neg-${NEG_DATE}.json" matchedCount)"
  neg_mismatch="$(harness_json_field "$HARNESS_OUT/recon-neg-${NEG_DATE}.json" mismatchCount)"
  if [[ "$neg_matched" == "$((NEG_EXPECTED - 1))" && "$neg_mismatch" == "1" ]]; then
    log "  [OK] 대조군이 1건을 잡았다: matched=$neg_matched mismatch=$neg_mismatch"
  else
    warn "대조군 검출 실패: matched=$neg_matched(기대 $((NEG_EXPECTED - 1))) mismatch=$neg_mismatch(기대 1)"
    CLEAN_FAIL=1
  fi
  # 대사 대상 파일은 정상 CSV 로 되돌려 둔다. (DB 의 리포트는 대조군 상태로 남는다)
  cp "$clean_csv" "$HARNESS_ROOT/sample-data/pg_settlement_${NEG_DATE//-/}.csv"
else
  warn "정상 대사에서 불일치가 있어 대조군은 건너뛴다(원인을 먼저 봐야 한다)."
fi

# ── 정합성 불변식 판정 ─────────────────────────────────────────────────────
if (( KEEP_DATA )); then
  HTTP_FOR_CHECK=-1
  log "--keep-data: HTTP 201 ↔ DB 주문 수 비교는 이전 데이터가 섞여 의미가 없으므로 건너뛴다."
else
  HTTP_FOR_CHECK="$HTTP_201"
fi
harness_verify "$NEG_DATE" "$NEG_ORDER" "$HTTP_FOR_CHECK"

python3 - "$HARNESS_OUT/meta.json" "$PROFILE" "$TEST_ID" "$K6_EXIT" "${HARNESS_FAILURES}" \
  "$HTTP_201" "$KEEP_DATA" "$NEG_DATE" "$NEG_ORDER" <<'PY'
import json
import sys

path, profile, test_id, k6_exit, failures, http_201, keep_data, neg_date, neg_order = sys.argv[1:10]
with open(path, "w", encoding="utf-8") as handle:
    json.dump(
        {
            "test_id": test_id,
            "profile": profile,
            "k6_exit_code": int(k6_exit),
            "consistency_failures": failures,
            "http_201": int(http_201),
            "keep_data": keep_data == "1",
            "negative_control": {"date": neg_date, "order_no": neg_order},
            "note": "k6 임계값 실패는 포화 시 정상이며 consistency_failures 와 무관하다.",
        },
        handle,
        ensure_ascii=False,
        indent=2,
    )
PY

harness_print_result "$PROFILE"
if [[ "${HARNESS_FAILURES}" == "0" && ${CLEAN_FAIL} -eq 0 ]]; then
  log "판정: PASS — 정합성 불변식 위반 0건."
  exit 0
fi
log "판정: FAIL — $HARNESS_OUT/consistency.txt 의 FAIL 행을 확인하라."
exit 1
