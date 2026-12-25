// HLD11: steady traffic through the gateway, four kinds of request, each at its own rate, for DURATION:
//   rooms          GET  /api/rooms                   the room list              (bookings only)
//   book           POST /api/bookings                a new booking              (bookings -> payments -> notifications)
//   receipt        GET  /api/payments/<id>           a booking's payment        (payments only)
//   notifications  GET  /api/notifications?user=...  a person's messages        (notifications only)
// People give up after TIMEOUT (3 s): counted as failed, like a 5xx answer.
// Env: BASE (http://gateway = the services, http://gateway-mono = the monolith), DURATION, ROOMS, BOOK, RECEIPT, NOTIFY.
import http from 'k6/http';
import exec from 'k6/execution';
import { BASE, USERS, login, pick } from './common.js';

const DURATION = __ENV.DURATION || '40s';
const TIMEOUT = __ENV.TIMEOUT || '3s';
const RATES = { rooms: +(__ENV.ROOMS || 20), book: +(__ENV.BOOK || 4), receipt: +(__ENV.RECEIPT || 4),
                notifications: +(__ENV.NOTIFY || 8) };

function scenario(name) {
  return { executor: 'constant-arrival-rate', rate: RATES[name], timeUnit: '1s', duration: DURATION,
           preAllocatedVUs: 4 * RATES[name] + 10, maxVUs: 10 * RATES[name] + 20, exec: name };
}

export const options = {
  scenarios: { rooms: scenario('rooms'), book: scenario('book'), receipt: scenario('receipt'),
               notifications: scenario('notifications') },
  summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
};

export function setup() {
  return login();
}

function auth(tokens, i) {
  const t = tokens[pick(i, USERS)];
  return { t, params: { headers: { Authorization: `Bearer ${t.token}`, 'Content-Type': 'application/json' },
                        timeout: TIMEOUT } };
}

export function rooms(tokens) {
  const { params } = auth(tokens, exec.scenario.iterationInTest);
  http.get(`${BASE}/api/rooms`, params);
}

export function book(tokens) {
  const i = exec.scenario.iterationInTest;
  const { t, params } = auth(tokens, i + 7);
  const room = `room-${String(1 + pick(i, 20)).padStart(2, '0')}`;
  const start = new Date(Date.UTC(2026, 11, 1, 9) + pick(i + 3, 2000) * 3600e3).toISOString();
  http.post(`${BASE}/api/bookings`, JSON.stringify({ room, start, hours: 1 + pick(i + 5, 3), user: t.user }), params);
}

export function receipt(tokens) {
  const i = exec.scenario.iterationInTest;
  const { params } = auth(tokens, i + 11);
  http.get(`${BASE}/api/payments/${1 + pick(i, 1000)}`, params);
}

export function notifications(tokens) {
  const i = exec.scenario.iterationInTest;
  const { t, params } = auth(tokens, i + 13);
  http.get(`${BASE}/api/notifications?user=${t.user}`, params);
}
