// HLD11: a booking's page (the booking, its payment, its messages: three owners) at RATE a second for DURATION.
//   BASE=http://gateway-mono            the monolith: three function calls
//   BASE=http://gateway FANOUT=seq      the services: bookings calls payments, then notifications
//   BASE=http://gateway FANOUT=par      the services: all three at once
import http from 'k6/http';
import exec from 'k6/execution';
import { BASE, USERS, login, pick } from './common.js';

export const options = {
  scenarios: { page: { executor: 'constant-arrival-rate', rate: +(__ENV.RATE || 20), timeUnit: '1s',
                       duration: __ENV.DURATION || '20s', preAllocatedVUs: 20, maxVUs: 100 } },
  summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
};

export function setup() {
  return login();
}

export default function (tokens) {
  const i = exec.scenario.iterationInTest;
  const t = tokens[pick(i, USERS)];
  http.get(`${BASE}/api/bookings/${1 + pick(i + 1, 1000)}/page?fanout=${__ENV.FANOUT || 'seq'}`,
           { headers: { Authorization: `Bearer ${t.token}` } });
}
