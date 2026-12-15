// Shared k6 load test. Runs on the load-generator machine, never on the potato.
//
// Closed model ("how many users can it take?"):
//   k6 run -e BASE_URL=http://potato:8080 -e TARGET_PATH=/health tools/k6/load-test.js
//
// Open model (fixed requests/sec; the fairer way to compare latency between variants):
//   k6 run -e SCENARIO=rate -e RATE=300 -e BASE_URL=http://potato:8080 tools/k6/load-test.js
//
// Save the summary into the experiment folder:
//   k6 run -e SUMMARY_OUT=experiments/NNN-x/results/variant-a-run1.json ...

import http from 'k6/http';
import { check, sleep } from 'k6';
import { textSummary } from 'https://jslib.k6.io/k6-summary/0.0.2/index.js';

const BASE_URL = __ENV.BASE_URL || 'http://potato:8080';
const TARGET_PATH = __ENV.TARGET_PATH || '/';
const SCENARIO = __ENV.SCENARIO || 'ramp';
const RATE = Number(__ENV.RATE || 100);

const scenarios = {
  // Users ramp up in steps. Watch where p95 bends and errors start.
  ramp: {
    executor: 'ramping-vus',
    startVUs: 0,
    stages: [
      { duration: '1m', target: 10 },   // warm-up (JITs, caches, connection pools)
      { duration: '2m', target: 50 },
      { duration: '2m', target: 100 },
      { duration: '2m', target: 200 },
      { duration: '2m', target: 400 },
      { duration: '30s', target: 0 },
    ],
  },
  // A constant arrival rate does not slow down when the server does, so it
  // shows the real tail latency (no coordinated omission).
  rate: {
    executor: 'constant-arrival-rate',
    rate: RATE,
    timeUnit: '1s',
    duration: '5m',
    preAllocatedVUs: Math.max(50, RATE),
    maxVUs: RATE * 5,
  },
};

export const options = {
  scenarios: { [SCENARIO]: scenarios[SCENARIO] },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<500'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const res = http.get(`${BASE_URL}${TARGET_PATH}`);
  check(res, { 'status is 2xx': (r) => r.status >= 200 && r.status < 300 });
  if (SCENARIO === 'ramp') sleep(1); // think time for "users"; none in open model
}

export function handleSummary(data) {
  const out = __ENV.SUMMARY_OUT || 'summary.json';
  return {
    stdout: textSummary(data, { indent: ' ', enableColors: true }),
    [out]: JSON.stringify(data, null, 2),
  };
}
