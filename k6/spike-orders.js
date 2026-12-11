import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';
import { randomIntBetween } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

/*
 * 주문 생성 부하 — 도착률(arrival rate) 기준 시나리오.
 *
 * 기존 k6/load-test.js 는 ramping-vus(동시 사용자 수) 기준이라 "초당 몇 건"이 지연에 따라 흔들린다.
 * 이 스크립트는 constant/ramping-arrival-rate 로 "초당 N건"을 고정한다. 포화 상태에서도 요청을 계속
 * 밀어넣으므로, 처리 못 한 요청은 대기하거나 실패하고, 발생기가 못 낸 요청은 dropped_iterations 로 드러난다.
 *
 * ── 프로파일(PROFILE) ──────────────────────────────────────────────────────
 * flat      : 고정 FLAT_RATE(기본 1,000/s)를 DURATION(기본 30s) 동안. 기본값. 총 30,000건.
 *             30,000/s(90만 건)는 단일 Postgres·단일 order-api·단일 k6 로 설명할 수 없는 숫자라
 *             기본값에서 뺐다. 1,000/s 는 코드 설정(배치·폴링·풀 크기)과 1:1 로 계산해 설명할 수 있고,
 *             아웃박스 발행 상한을 100/s 에서 끌어올린 전/후를 같은 조건으로 비교할 수 있는 규모다.
 *             더 크게 보려면 RATE=30000 처럼 명시한다(그때는 dropped_iterations 를 먼저 확인한다).
 * baseline  : ramping-arrival-rate 로 0 → PEAK_RATE(기본 1,200/s)까지 5분간 5단계 상승.
 *             p99 가 꺾이고 실패가 생기는 지점(무릎)을 찾는 용량 측정용. 그 값이 spike/soak 의 기준이 된다.
 * spike     : 1분 baseline(BASE_RATE, 기본 600/s) → 30초 급증(PEAK_RATE × 1.5 = 1,800/s) → 1분 baseline.
 *             세 시나리오를 시간차로 붙여 급증과 회복 구간을 phase 태그로 나눠 본다.
 * soak      : baseline 무릎의 50%(기본 600/s)를 SOAK_DURATION(기본 30분). 누수·커넥션 고갈·GC·디스크처럼
 *             "짧게는 안 보이고 길게 보이는" 문제를 찾는다. 30분 × 600/s = 108만 건이므로
 *             디스크·소요 시간을 먼저 계산하고 돌린다(docs/load-test.md 4-3절).
 * ── 지표 ──────────────────────────────────────────────────────────────────
 * - dropped_iterations > 0 : 발생기(k6)가 목표 도착률을 못 냈다. 이 실행의 지연·실패는 "시스템 한계"가
 *                            아니라 "발생기 한계"가 섞인 값이므로 그대로 인용하면 안 된다.
 * - order_created_total    : 201 을 받은 건수. DB orders 수와 같아야 한다(하네스가 비교).
 * - order_status_*_total   : 201/400/429/500/503/other 버킷. 5xx 인지 4xx 인지 구분용.
 * - http_req_failed, http_req_duration(p95/p99), checks
 * thresholds 는 합격선이 아니라 관찰용이다. 포화 구간의 임계값 실패는 정상이고,
 * scripts/spike-run.sh 는 k6 종료 코드를 판정에 쓰지 않는다(summary.json 존재만 본다).
 *
 * 이 파일은 실제 order-api 에 대해 실행해 본 적이 없다. 수치는 목표·가정이지 측정값이 아니다.
 */

const PROFILE = (__ENV.PROFILE || 'flat').toLowerCase();
const BASE_URL = __ENV.BASE_URL || 'http://localhost:8081';
const SELLERS = Number(__ENV.SELLERS || 20);
const TEST_ID = __ENV.TEST_ID || 'adhoc';

// 기본값은 "설명 가능한 포트폴리오 수치"에서 왔다. 근거는 docs/load-test.md 1-1절·4-5절.
const FLAT_RATE = Number(__ENV.FLAT_RATE || 1000);
const PEAK_RATE = Number(__ENV.PEAK_RATE || 1200);
const BASELINE_MINUTES = Number(__ENV.BASELINE_MINUTES || 5);
const BASE_RATE = Number(__ENV.BASE_RATE || 600);
const SPIKE_FACTOR = Number(__ENV.SPIKE_FACTOR || 1.5);
const SOAK_FACTOR = Number(__ENV.SOAK_FACTOR || 0.5);
const SOAK_DURATION = __ENV.SOAK_DURATION || '30m';
const DURATION = __ENV.DURATION || '30s';

const VALID_PROFILES = ['flat', 'default', 'baseline', 'spike', 'soak'];
if (!VALID_PROFILES.includes(PROFILE)) {
  throw new Error(
    `알 수 없는 PROFILE=${PROFILE}. 사용 가능: flat(default) | baseline | spike | soak`,
  );
}

/**
 * 프로파일별 목표 도착률(건/초). RATE 를 주면 그것을 쓴다. 안 주면 flat 1,000(기본),
 * spike = PEAK_RATE × 1.5, soak = PEAK_RATE × 0.5. PEAK_RATE 자체가 측정값이 아니라
 * "단일 Postgres 한 대에서 무릎이 나올 만한 자리"로 잡은 시작값이므로, baseline 을 먼저 돌려
 * 실제 무릎을 찾은 뒤 PEAK_RATE 를 그 값으로 바꿔 쓰는 것이 정상적인 순서다.
 */
function resolveRate() {
  if (__ENV.RATE) {
    return Number(__ENV.RATE);
  }
  switch (PROFILE) {
    case 'baseline':
      return PEAK_RATE;
    case 'spike':
      return Math.round(PEAK_RATE * SPIKE_FACTOR);
    case 'soak':
      return Math.round(PEAK_RATE * SOAK_FACTOR);
    default:
      return FLAT_RATE;
  }
}

const RATE = resolveRate();
if (!Number.isFinite(RATE) || RATE <= 0) {
  throw new Error(`RATE 가 올바르지 않다: ${__ENV.RATE}`);
}

/**
 * VU 수 산정. constant-arrival-rate 는 "VU 수 × (1/지연)" 만큼의 도착률을 낸다.
 * 목표 도착률에서 평균 지연이 50ms 라면 rate×0.05 개, 200ms 라면 rate×0.2 개가 필요하다.
 * preAllocatedVUs 는 50ms 가정, maxVUs 는 200ms 가정에서 온 값이고, 둘 다 env 로 덮을 수 있다.
 * (기본 1,000/s 라면 50·200 VU, 급증 1,800/s 라면 90·360 VU 가 필요하다는 뜻이다.)
 * 더 느려지면 k6 가 maxVUs 까지 늘리다가 그마저 부족하면 dropped_iterations 로 한계를 알린다.
 */
function vuPlan(rate) {
  const pre = Number(__ENV.PRE_ALLOCATED_VUS || Math.max(Math.ceil(rate * 0.05), 10));
  const max = Number(__ENV.MAX_VUS || Math.max(Math.ceil(rate * 0.2), pre));
  return { preAllocatedVUs: pre, maxVUs: max };
}

function durationToSeconds(text) {
  const match = /^(\d+(?:\.\d+)?)([smh])$/.exec(String(text).trim());
  if (!match) {
    throw new Error(`시간 표기를 읽을 수 없다: ${text} (예: 30s, 1m, 30m)`);
  }
  const value = Number(match[1]);
  return match[2] === 's' ? value : match[2] === 'm' ? value * 60 : value * 3600;
}

/** baseline: 5단계로 나눠 올린다. 5분이면 1분마다 20%씩. */
function baselineStages() {
  const steps = 5;
  const perStep = BASELINE_MINUTES / steps;
  const stages = [];
  for (let i = 1; i <= steps; i += 1) {
    stages.push({
      duration: `${perStep}m`,
      target: Math.max(Math.round((PEAK_RATE * i) / steps), 1),
    });
  }
  return stages;
}

/** spike: 앞 1분 baseline, 30초 급증, 뒤 1분 baseline. 세 시나리오를 시간차로 붙인다. */
function spikeScenarios() {
  const preSeconds = 60;
  const spikeSeconds = durationToSeconds(DURATION);
  return {
    pre_baseline: {
      executor: 'ramping-arrival-rate',
      startRate: 0,
      timeUnit: '1s',
      ...vuPlan(BASE_RATE),
      stages: [
        { duration: '10s', target: BASE_RATE },
        { duration: `${preSeconds - 10}s`, target: BASE_RATE },
      ],
      gracefulStop: '10s',
      tags: { phase: 'pre_baseline' },
    },
    spike: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: `${spikeSeconds}s`,
      startTime: `${preSeconds}s`,
      ...vuPlan(RATE),
      gracefulStop: '10s',
      tags: { phase: 'spike' },
    },
    post_baseline: {
      executor: 'ramping-arrival-rate',
      startRate: BASE_RATE,
      timeUnit: '1s',
      ...vuPlan(BASE_RATE),
      startTime: `${preSeconds + spikeSeconds}s`,
      stages: [{ duration: '60s', target: BASE_RATE }],
      gracefulStop: '10s',
      tags: { phase: 'post_baseline' },
    },
  };
}

function buildScenarios() {
  switch (PROFILE) {
    case 'baseline':
      return {
        baseline: {
          executor: 'ramping-arrival-rate',
          startRate: 0,
          timeUnit: '1s',
          ...vuPlan(PEAK_RATE),
          stages: baselineStages(),
          gracefulStop: '10s',
        },
      };
    case 'spike':
      return spikeScenarios();
    case 'soak':
      return {
        soak: {
          executor: 'constant-arrival-rate',
          rate: RATE,
          timeUnit: '1s',
          duration: SOAK_DURATION,
          ...vuPlan(RATE),
          gracefulStop: '30s',
        },
      };
    default:
      return {
        place_orders: {
          executor: 'constant-arrival-rate',
          rate: RATE,
          timeUnit: '1s',
          duration: DURATION,
          ...vuPlan(RATE),
          gracefulStop: '30s',
        },
      };
  }
}

export const options = {
  scenarios: buildScenarios(),
  // 관찰용 임계값. 포화 시 여기서 실패하는 것이 정상이며, 하네스는 이 종료 코드로 판정하지 않는다.
  thresholds: {
    http_req_failed: [{ threshold: 'rate<0.01', abortOnFail: false }],
    checks: [{ threshold: 'rate>0.99', abortOnFail: false }],
  },
  // summary.json 의 모든 지표에 실행 식별자를 남겨 Grafana·DB 스냅샷과 짝지을 수 있게 한다.
  tags: { profile: PROFILE, test_id: TEST_ID },
  noConnectionReuse: false,
};

const orderCreated = new Counter('order_created_total');

// 상태코드 분포는 태그가 아니라 고정 버킷 카운터로 남긴다.
// k6 요약에는 threshold 가 걸린 지표의 태그 조합만 하위 지표로 나오므로, 태그만 붙인 카운터는
// summary.json 에서 분포를 볼 수 없다. 버킷을 init 시점에 고정해 두면 항상 남는다.
const STATUS_BUCKETS = ['201', '400', '429', '500', '503', 'other'];
const orderStatusCounters = {};
STATUS_BUCKETS.forEach((bucket) => {
  orderStatusCounters[bucket] = new Counter(`order_status_${bucket}_total`);
});

function statusBucket(status) {
  return STATUS_BUCKETS.includes(String(status)) ? String(status) : 'other';
}

function hasOrderNo(res) {
  try {
    const body = res.json();
    return typeof body.orderNo === 'string' && body.orderNo.length > 0;
  } catch (e) {
    return false;
  }
}

export default function () {
  const body = JSON.stringify({
    sellerId: randomIntBetween(1, SELLERS),
    customerId: randomIntBetween(1, 100000),
    currency: 'KRW',
    lines: [
      {
        productId: randomIntBetween(1000, 1200),
        quantity: randomIntBetween(1, 5),
        unitPrice: randomIntBetween(1000, 100000),
      },
    ],
  });

  const res = http.post(`${BASE_URL}/orders`, body, {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: 'POST /orders' },
  });

  orderStatusCounters[statusBucket(res.status)].add(1);
  if (res.status === 201) {
    orderCreated.add(1);
  }

  check(res, {
    '201 Created': (r) => r.status === 201,
    'has orderNo': (r) => r.status === 201 && hasOrderNo(r),
  });
}

function metricValue(data, name, key) {
  const metric = data.metrics[name];
  if (!metric || !metric.values || metric.values[key] === undefined) {
    return 0;
  }
  return metric.values[key];
}

/** 상태코드별 건수(고정 버킷). */
function statusBreakdown(data) {
  return STATUS_BUCKETS.map((bucket) => ({
    bucket,
    count: metricValue(data, `order_status_${bucket}_total`, 'count'),
  })).filter((entry) => entry.count > 0);
}

export function handleSummary(data) {
  const dir = __ENV.SUMMARY_DIR || '.';
  const dropped = data.metrics.dropped_iterations ? data.metrics.dropped_iterations.values.count : 0;
  const lines = [
    '',
    '─ k6 요약 ─────────────────────────────────────────────',
    `profile=${PROFILE} test_id=${TEST_ID} target_rate=${RATE}/s`,
    `iterations=${metricValue(data, 'iterations', 'count')}  http_reqs=${metricValue(data, 'http_reqs', 'count')}` +
      ` (${metricValue(data, 'http_reqs', 'rate').toFixed(1)}/s)`,
    `dropped_iterations=${dropped}${dropped > 0 ? '  ← 부하 발생기 한계. 시스템 한계와 구분해서 읽어라.' : ''}`,
    `http_req_failed=${(metricValue(data, 'http_req_failed', 'rate') * 100).toFixed(2)}%` +
      `  checks=${(metricValue(data, 'checks', 'rate') * 100).toFixed(2)}%`,
    `http_req_duration p50=${metricValue(data, 'http_req_duration', 'p(50)').toFixed(1)}ms` +
      ` p95=${metricValue(data, 'http_req_duration', 'p(95)').toFixed(1)}ms` +
      ` p99=${metricValue(data, 'http_req_duration', 'p(99)').toFixed(1)}ms`,
    `order_created_201=${metricValue(data, 'order_created_total', 'count')}`,
    `상태코드 분포: ${statusBreakdown(data).map((s) => `${s.bucket}=${s.count}`).join(' ') || '없음'}`,
    '──────────────────────────────────────────────────────',
    '',
  ];

  return {
    [`${dir}/summary.json`]: JSON.stringify(data, null, 2),
    stdout: `${lines.join('\n')}\n`,
  };
}
