// Flash sale load test: buyers ramp up to 500 and keep hitting POST /orders.
// Run: k6 run loadtest/k6_flash_sale.js
import http from 'k6/http';
import { check, fail } from 'k6';
import { Counter } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const STOCK = 100; // /admin/reset sets stock to 100

// Count each outcome separately
const created = new Counter('orders_created');
const soldOut = new Counter('orders_sold_out');
const rateLimited = new Counter('orders_rate_limited');

// 201 (created), 200 (replay) and 409 (sold out) are all CORRECT answers, not failures
http.setResponseCallback(http.expectedStatuses(200, 201, 409));

export const options = {
  scenarios: {
    flash_sale: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '3s', target: 500 },  // 0 -> 500 buyers in 3 seconds
        { duration: '10s', target: 500 }, // 500 buyers keep buying for 10 seconds
        { duration: '2s', target: 0 },    // ramp down
      ],
      gracefulRampDown: '2s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],    // under 1% real errors
    http_req_duration: ['p(95)<500'],  // 95% of requests answered within 0.5 seconds
  },
};

// Runs once before the test: start from 100 phones, 0 orders
export function setup() {
  const res = http.post(`${BASE}/admin/reset`);
  if (res.status !== 200) fail(`reset failed: ${res.status}`);
}

// Each iteration = one buyer trying to buy one phone
export default function () {
  const key = `k6-${__VU}-${__ITER}-${Date.now()}`; // unique key per purchase
  const res = http.post(
    `${BASE}/orders`,
    JSON.stringify({ product_id: 1, quantity: 1 }),
    { headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key } },
  );

  if (res.status === 201) created.add(1);
  else if (res.status === 409) soldOut.add(1);
  else if (res.status === 429) rateLimited.add(1);

  check(res, { 'answered correctly (201/409)': (r) => r.status === 201 || r.status === 409 });
}

// Runs once after the test: the MOST important check, no overselling
export function teardown() {
  const stats = http.get(`${BASE}/admin/stats`).json();
  console.log(`FINAL: units_sold=${stats.units_sold} stock_left=${stats.stock_left} oversold_by=${stats.oversold_by}`);
  if (stats.oversold_by !== 0) fail(`OVERSOLD by ${stats.oversold_by}!`);
  if (stats.units_sold !== STOCK) fail(`expected ${STOCK} sold, got ${stats.units_sold}`);
}