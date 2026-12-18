// HLD09: people asking a CDN edge for photos.
//   MODE=pass   one person asks for every photo once, in order (on a fresh edge: every one a miss)
//   MODE=crowd  VUS people (20) make REQUESTS requests (10,000) between them, all at once; popular photos are
//               asked for far more often (photo k in proportion to 1/k, a Zipf shape), the same sequence every run
// The edge says what it did in X-Cache-Status; each answer is counted as edge_HIT, edge_MISS, ...
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const EDGE = __ENV.EDGE || 'http://edge-a';
const PREFIX = __ENV.PREFIX || '/photos/';
const MODE = __ENV.MODE || 'pass';
const KEYS = JSON.parse(open('/runs/edge/keys.json'));
const REQUESTS = MODE === 'pass' ? KEYS.length : Number(__ENV.REQUESTS || 10000);
const STATUSES = ['HIT', 'MISS', 'EXPIRED', 'REVALIDATED', 'STALE', 'UPDATING', 'BYPASS'];
const counted = Object.fromEntries(STATUSES.map((s) => [s, new Counter(`edge_${s}`)]));

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    people: {
      executor: 'shared-iterations',
      vus: MODE === 'pass' ? 1 : Number(__ENV.VUS || 20),
      iterations: REQUESTS,
      maxDuration: '5m',
    },
  },
};

// Zipf: photo k (k = 1, 2, 3...) is asked for in proportion to 1/k.
const cdf = [];
let acc = 0;
const total = KEYS.reduce((sum, _, k) => sum + 1 / (k + 1), 0);
KEYS.forEach((_, k) => { acc += 1 / (k + 1) / total; cdf.push(acc); });

function pick(i) {
  // the i-th request's photo: a hash of i turned into a number in [0, 1), so every run asks the same sequence
  let x = ((i + 1) * 2654435761) % 4294967296;
  x = (x ^ (x >>> 16)) >>> 0;
  x = Math.imul(x, 2246822507) >>> 0;
  x = (x ^ (x >>> 13)) >>> 0;
  const k = cdf.findIndex((c) => x / 4294967296 < c);
  return KEYS[k < 0 ? KEYS.length - 1 : k];
}

export default function () {
  const i = exec.scenario.iterationInTest;
  const key = MODE === 'pass' ? KEYS[i] : pick(i);
  const res = http.get(`${EDGE}${PREFIX}${key}`, { tags: { name: 'photo' } });
  const status = res.headers['X-Cache-Status'];
  if (counted[status]) counted[status].add(1);
}
