import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

export let options = {
  scenarios: {
    post_ads: {
      executor: 'constant-vus',
      vus: 50,
      duration: '2m',
      exec: 'postAdHourly',
    },
    get_stats: {
      executor: 'constant-vus',
      vus: 10,
      duration: '2m',
      exec: 'getStats',
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<800', 'p(99)<1200'],
    http_req_failed: ['rate<0.01'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const contentTypeHeader = { headers: { 'Content-Type': 'application/json' } };
const errors = new Counter('errors');

function randomInt(min, max) {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

function randomFloat(min, max) {
  return Number((Math.random() * (max - min) + min).toFixed(2));
}

function randomPayload() {
  const date = new Date();
  date.setHours(date.getHours() - randomInt(0, 24));

  return JSON.stringify({
    Date: date.toISOString(),
    Hour: randomInt(0, 23),
    CabinetID: randomInt(1, 10),
    AdID: randomInt(1000, 1100),
    Impressions: randomInt(100, 1000),
    Clicks: randomInt(0, 100),
    Conversions: randomInt(0, 20),
    Cost: randomFloat(1, 50),
    Revenue: randomFloat(1, 100),
  });
}

export function postAdHourly() {
  const res = http.post(`${BASE_URL}/ads/hourly`, randomPayload(), contentTypeHeader);
  const ok = check(res, {
    'post status is 200': (r) => r.status === 200,
  });

  if (!ok) {
    errors.add(1);
  }

  sleep(0.1);
}

export function getStats() {
  const cabinetId = randomInt(1, 10);
  const res = http.get(`${BASE_URL}/ads/stats?cabinet_id=${cabinetId}`);
  const ok = check(res, {
    'get status is 200 or 204': (r) => r.status === 200 || r.status === 204,
  });

  if (!ok) {
    errors.add(1);
  }

  sleep(1);
}
