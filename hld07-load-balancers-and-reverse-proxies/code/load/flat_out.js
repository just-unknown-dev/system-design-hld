// Flat out: USERS people, each sending the next request the moment the last one is answered, for DURATION (a
// "closed" load: never more than USERS requests in flight). The most the system behind TARGET can answer.
// Every request writes one line to k6's log (when it started, its time, its status, which copy answered).
import http from 'k6/http';

const TARGET = __ENV.TARGET || 'http://lb';

export const options = {
	scenarios: {
		flat_out: {executor: 'constant-vus', vus: Number(__ENV.USERS || 32), duration: __ENV.DURATION || '20s'},
	},
	summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
	const t = Date.now();
	const res = http.get(`${TARGET}/page`, {timeout: '30s'});
	console.log(JSON.stringify({t, ms: +res.timings.duration.toFixed(3), s: res.status, c: res.headers['X-Served-By'] || ''}));
}
