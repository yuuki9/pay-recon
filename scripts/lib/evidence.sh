#!/usr/bin/env bash
# scripts/*.sh 가 source 하는 "증거 수집" 함수 모음 (환경 기록, k6 요약 파싱, 검증 실행, 결과 출력).
# 실행·플랫폼 제어는 lib/harness.sh 에 있다. 직접 실행하지 않는다.

harness_init_results() {  # $1 = test id 접두
  local prefix="$1"
  TEST_ID="${TEST_ID:-$(date +%Y%m%d-%H%M%S)-${prefix}}"
  HARNESS_OUT="loadtest-results/${TEST_ID}"
  mkdir -p "$HARNESS_OUT/pg"
  HARNESS_LOG="$HARNESS_OUT/run.log"
  : >"$HARNESS_LOG"
  log "결과 디렉터리: $HARNESS_OUT"
}


harness_capture_env() {  # $1 = 출력 파일
  local out="$1"
  {
    echo "test_id=${TEST_ID}"
    echo "profile=${PROFILE:-n/a}"
    echo "started_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "host_kernel=$(uname -sr)"
    echo "host_cpu_cores=$(nproc 2>/dev/null || echo unknown)"
    echo "host_mem_total=$(awk '/MemTotal/{printf "%.1f GiB", $2/1024/1024}' /proc/meminfo 2>/dev/null || echo unknown)"
    echo "docker_server=$(docker version --format '{{.Server.Version}}' 2>/dev/null || echo unknown)"
    echo "docker_cpu=$(docker info --format '{{.NCPU}}' 2>/dev/null || echo unknown)"
    echo "docker_mem_bytes=$(docker info --format '{{.MemTotal}}' 2>/dev/null || echo unknown)"
    echo "k6=$("$K6_BIN" version 2>/dev/null | head -n1)"
    echo "k6_instances=1"
    echo "git_commit=$(git -C "$HARNESS_ROOT" rev-parse --short HEAD 2>/dev/null || echo unknown)"
    echo "fee_rate=${FEE_RATE}"
    echo "base_url=${BASE_URL}"
    echo "order_api_instances=1"
    echo "settlement_worker_instances=1"
  } >"$out"
}

harness_capture_kafka() {  # $1 = 출력 파일 (부하 후에 부른다: 토픽이 생긴 뒤)
  local out="$1" parts
  parts="$("${COMPOSE[@]}" exec -T kafka kafka-topics.sh --bootstrap-server localhost:9092 \
    --describe --topic order.placed.v1 2>/dev/null | grep -c 'Partition:' || true)"
  printf 'kafka_partitions_order_placed_v1=%s\n' "${parts:-unknown}" >>"$out"
}


harness_build_k6_args() {
  local v
  HARNESS_K6_ARGS=("$K6_BIN" run)
  for v in BASE_URL RATE DURATION PEAK_RATE BASELINE_MINUTES BASE_RATE SPIKE_DURATION SOAK_DURATION SELLERS PRE_ALLOCATED_VUS MAX_VUS; do
    if [[ -n "${!v:-}" ]]; then HARNESS_K6_ARGS+=(-e "$v=${!v}"); fi
  done
  HARNESS_K6_ARGS+=(-e "PROFILE=${PROFILE}" -e "TEST_ID=${TEST_ID}" -e "SUMMARY_DIR=${HARNESS_OUT}")
}

harness_check_k6_summary() {
  [[ -f "$HARNESS_OUT/summary.json" ]] \
    || die "k6 가 summary.json 을 남기지 않았다(종료 코드 ${K6_EXIT}). 스크립트 오류·BASE_URL 연결을 확인하라."
}

harness_http_201() {
  python3 -c 'import json,sys
data = json.load(open(sys.argv[1]))
metric = data.get("metrics", {}).get("order_created_total", {})
print(int(metric.get("values", {}).get("count", 0)))' "$HARNESS_OUT/summary.json"
}

harness_dropped() {
  python3 -c 'import json,sys
data = json.load(open(sys.argv[1]))
metric = data.get("metrics", {}).get("dropped_iterations")
print(int(metric["values"]["count"]) if metric else 0)' "$HARNESS_OUT/summary.json"
}

# 정합성 검증. neg_date/neg_order 는 대사 대조군(일부러 어긋나게 한 CSV) 결과를 보기 위한 값이다.
harness_verify() {  # $1=neg_date $2=neg_order $3=http_201
  local neg_date="$1" neg_order="$2" http_201="$3"
  local -a args=(-v "fee_rate=${FEE_RATE}" -v "http_201=${http_201:-"-1"}")
  [[ -n "$neg_date" ]] && args+=(-v "neg_date=${neg_date}")
  [[ -n "$neg_order" ]] && args+=(-v "neg_order=${neg_order}")
  log "정합성 검증 실행: scripts/verify-consistency.sql"
  set +e
  harness_sql_file "$HARNESS_ROOT/scripts/verify-consistency.sql" "${args[@]}" 2>&1 | tee "$HARNESS_OUT/consistency.txt"
  local rc="${PIPESTATUS[0]}"
  set -e
  HARNESS_FAILURES="$(grep -oE 'SUMMARY failures=[0-9]+' "$HARNESS_OUT/consistency.txt" | tail -n1 | grep -oE '[0-9]+' || true)"
  if [[ -z "$HARNESS_FAILURES" ]]; then
    HARNESS_FAILURES="unknown"
    warn "검증 출력에서 SUMMARY 줄을 찾지 못했다(psql 종료 코드 $rc). consistency.txt 확인."
  fi
  return 0
}

harness_print_result() {  # $1 = 제목
  local title="$1" orders outbox
  orders="$(harness_sql -c "select count(*) from orders" 2>/dev/null | tr -d '[:space:]' || echo unknown)"
  outbox="$(harness_outbox_state)"
  log "──────── $title 요약 ────────"
  log "결과 디렉터리 : $HARNESS_OUT"
  log "k6 201 건수   : $(harness_http_201 2>/dev/null || echo n/a) / dropped_iterations=$(harness_dropped 2>/dev/null || echo n/a)"
  log "DB orders     : $orders"
  log "outbox 상태   : $outbox"
  log "정합성 위반   : ${HARNESS_FAILURES:-unknown}건 (workload 기준 PASS/FAIL 은 $HARNESS_OUT/consistency.txt)"
  log "증거 파일     : summary.json / consistency.txt / env.txt / pg/*.csv / recon-*.json"
}
