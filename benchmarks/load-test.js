import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE_URL = (__ENV.BASE_URL || 'http://localhost:8081').replace(/\/+$/, '');
const QUEUE_NAME = __ENV.QUEUE_NAME || 'benchmark';
const DELAY_MS = Number(__ENV.DELAY_MS ?? 10);
if (!Number.isFinite(DELAY_MS) || DELAY_MS < 0) {
  throw new Error(`DELAY_MS must be a non-negative number, got: ${__ENV.DELAY_MS}`);
}

export const jobsEnqueuedCounter = new Counter('jobs_enqueued_counter');
export const enqueueDurationTrend = new Trend('enqueue_duration_ms', true);

export const options = {
  stages: [
    { duration: '5s', target: 20 },  // ramp up to 20 VUs
    { duration: '30s', target: 20 }, // sustain 20 VUs
    { duration: '5s', target: 0 },   // ramp down cleanly
  ],
  thresholds: {
    checks: ['rate>0.99'],
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<250', 'p(99)<500'],
    enqueue_duration_ms: ['p(95)<250', 'p(99)<500'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const payload = JSON.stringify({
    queueName: QUEUE_NAME,
    jobType: 'EMAIL_DISPATCH',
    priority: ((__ITER % 10) + 1),
    maxRetries: 3,
    payload: {
      to: `bench-vu${__VU}-${__ITER}@example.com`,
      subject: 'JobForge k6 load test',
      delayMs: DELAY_MS,
    },
  });

  const params = {
    headers: { 'Content-Type': 'application/json' },
    tags: { endpoint: 'enqueue_job' },
  };

  const res = http.post(`${BASE_URL}/api/v1/jobs`, payload, params);
  enqueueDurationTrend.add(res.timings.duration);

  const ok = check(res, {
    'status is 201 Created': (r) => r.status === 201,
    'returns job id': (r) => {
      try {
        return Boolean(r.json('id'));
      } catch (_) {
        return false;
      }
    },
    'initial status is PENDING': (r) => {
      try {
        return r.json('status') === 'PENDING';
      } catch (_) {
        return false;
      }
    },
  });

  if (ok) {
    jobsEnqueuedCounter.add(1);
  }

  // Brief think time to keep sustained load realistic while still stressing SKIP LOCKED claiming
  sleep(0.05);
}
