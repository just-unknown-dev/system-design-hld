// HLD11: shared by the k6 scripts. Tokens for USERS people from the gateway's login (a test stand-in), and a fixed
// pseudo-random sequence (the same every run).
import http from 'k6/http';

export const BASE = __ENV.BASE || 'http://gateway';
export const USERS = 200;

export function login(n = USERS, ttl = 3600) {
  const tokens = [];
  for (let i = 1; i <= n; i++) {
    const user = `user-${String(i).padStart(3, '0')}`;
    const r = http.post(`${BASE}/api/login`, JSON.stringify({ user, ttl }), { headers: { 'Content-Type': 'application/json' } });
    tokens.push({ user, token: r.json('token') });
  }
  return tokens;
}

export function pick(i, n) {          // a fixed pseudo-random number in [0, n) for the i-th request
  let x = Math.imul(i + 1, 2654435761) >>> 0;
  x = Math.imul(x ^ (x >>> 15), 2246822507) >>> 0;
  x = (x ^ (x >>> 13)) >>> 0;
  return x % n;
}
