// HLD11: the gateway's front door.
//   PART=auth    100 requests for the room list with each kind of token: none, forged, expired, valid (a different
//                token for every request: the limit counts per token, so no request here is ever limited)
//   PART=burst   one person (one token) sends RATE requests a second for DURATION: the gateway's limit
//                (10 a second, bursts of 20) lets some through and answers the rest 429
import http from 'k6/http';
import exec from 'k6/execution';
import { BASE, login } from './common.js';

const PART = __ENV.PART || 'auth';
const KINDS = ['none', 'forged', 'expired', 'valid'];

export const options = PART === 'auth'
  ? { scenarios: { auth: { executor: 'shared-iterations', vus: 4, iterations: 400 } } }
  : { scenarios: { burst: { executor: 'constant-arrival-rate', rate: +(__ENV.RATE || 100), timeUnit: '1s',
                            duration: __ENV.DURATION || '3s', preAllocatedVUs: 50, maxVUs: 100 } } };

export function setup() {
  const n = PART === 'auth' ? 100 : 1;
  const valid = login(n).map((t) => t.token);
  const expired = login(n, -60).map((t) => t.token);           // expired a minute ago
  const forged = valid.map((t) => {                             // someone else's name on a real signature
    const [user, exp, sig] = t.split('.');
    return `user-999.${exp}.${sig}`;
  });
  return { none: valid.map(() => null), forged, expired, valid };
}

export default function (tokens) {
  const i = exec.scenario.iterationInTest;
  const kind = PART === 'auth' ? KINDS[i % 4] : 'valid';
  const token = tokens[kind][PART === 'auth' ? Math.floor(i / 4) : 0];
  const headers = token ? { Authorization: `Bearer ${token}` } : {};
  http.get(`${BASE}/api/rooms`, { headers, tags: { kind } });
}
