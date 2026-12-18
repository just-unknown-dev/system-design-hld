// Three clients that each keep ONE connection open and send request after request on it, at different rates:
// a busy one (BUSY a second), a medium one (MEDIUM) and a quiet one (QUIET). Each line of k6's log says which client
// sent the request and which copy answered. Through an L4 balancer each connection sticks to one copy; through L7
// every request is placed on its own.
import http from 'k6/http';
import exec from 'k6/execution';

const TARGET = __ENV.TARGET || 'http://lb';
const DURATION = __ENV.DURATION || '30s';
const client = (rate) => ({
	executor: 'constant-arrival-rate', rate, timeUnit: '1s', duration: DURATION,
	preAllocatedVUs: 1, maxVUs: 1,   // one VU = one connection, reused for every request
	exec: 'send',
});

export const options = {
	scenarios: {
		busy: client(Number(__ENV.BUSY || 40)),
		medium: client(Number(__ENV.MEDIUM || 20)),
		quiet: client(Number(__ENV.QUIET || 10)),
	},
	summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export function send() {
	const t = Date.now();
	const res = http.get(`${TARGET}/page`, {timeout: '30s'});
	console.log(JSON.stringify({t, ms: +res.timings.duration.toFixed(3), s: res.status,
		c: res.headers['X-Served-By'] || '', client: exec.scenario.name}));
}
