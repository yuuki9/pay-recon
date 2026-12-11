import http from 'k6/http';
import { check } from 'k6';
import { randomIntBetween } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

// 주문 생성 부하 테스트.
// 여기 적힌 p99 300ms, 실패율 1%는 "측정값"이 아니라 이 프로젝트가 스스로 정한 합격선(임계값)이다.
// 실제 측정 결과는 k6 실행 후 요약에 나오며, README의 "검증 계획"에 기록한다.
export const options = {
  scenarios: {
    place_orders: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '30s', target: 20 },
        { duration: '1m', target: 50 },
        { duration: '1m', target: 200 },
        { duration: '30s', target: 0 },
      ],
      gracefulRampDown: '10s',
    },
  },
  thresholds: {
    http_req_duration: ['p(99)<300'],
    http_req_failed: ['rate<0.01'],
    checks: ['rate>0.99'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8081';

export default function () {
  const sellerId = randomIntBetween(1, 20);
  const body = JSON.stringify({
    sellerId: sellerId,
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

  check(res, {
    '201 Created': (r) => r.status === 201,
    'has orderNo': (r) => {
      try {
        return typeof r.json('orderNo') === 'string' && r.json('orderNo').length > 0;
      } catch (e) {
        return false;
      }
    },
  });
}
