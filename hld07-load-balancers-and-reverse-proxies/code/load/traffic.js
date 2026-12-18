// RATE requests a second arriving at random moments, for DURATION, sent to TARGET (default: the load balancer, L7).
// New ones keep coming whether or not the last ones were answered, the way real users do (an "open" load): each
// starts at its turn plus a random wait (exponential, 0.5 s on average), so arrivals bunch up and thin out.
//   POST_PCT  how many in 100 are bookings (POST /bookings with a new id); the rest are page views (GET /page)
//   NEW_CONN  1 = a new connection for every request (with TLS: a new handshake every time); default: reuse them
//   RUN       a name for this run, so booking ids never repeat across runs
// Every request writes one line (when it started, its time, its status, which copy answered) to k6's log, which
// run_experiments.py reads from k6's stderr (--log-output=stderr) and turns into per-second numbers.
import http from 'k6/http';
import {sleep} from 'k6';
import exec from 'k6/execution';

const RATE = Number(__ENV.RATE || 150);
const TARGET = __ENV.TARGET || 'http://lb';
const POST_PCT = Number(__ENV.POST_PCT || 0);
const RUN = __ENV.RUN || 'try';

export const options = {
	scenarios: {
		open: {
			executor: 'constant-arrival-rate',
			rate: RATE,
			timeUnit: '1s',
			duration: __ENV.DURATION || '30s',
			preAllocatedVUs: Math.min(1000, RATE * 4),   // ready before they're needed: k6 skips a request when none is free
			maxVUs: 1000,
		},
	},
	noConnectionReuse: __ENV.NEW_CONN === '1',
	summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
	sleep(-Math.log(1 - Math.random()) * 0.5);
	const t = Date.now();
	let res, id = '';
	if (Math.random() * 100 < POST_PCT) {
		id = `${RUN}-${exec.vu.idInTest}-${exec.vu.iterationInInstance}`;
		res = http.post(`${TARGET}/bookings`, JSON.stringify({id}),
			{headers: {'Content-Type': 'application/json', 'X-Req': id}, timeout: '30s'});
	} else {
		res = http.get(`${TARGET}/page`, {timeout: '30s'});
	}
	const tm = res.timings;
	console.log(JSON.stringify({
		t,                                          // when it started (ms since 1970, the VM's clock)
		ms: +tm.duration.toFixed(3),                // sending + waiting + receiving
		conn: +(tm.blocked + tm.connecting + tm.tls_handshaking).toFixed(3),  // getting a connection (and TLS) first
		tls: +tm.tls_handshaking.toFixed(3),
		s: res.status,                              // 0 = no answer at all
		c: res.headers['X-Served-By'] || '',        // which copy answered
		m: res.request.method,
		id,
	}));
}
