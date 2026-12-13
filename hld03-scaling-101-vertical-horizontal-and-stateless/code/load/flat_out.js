// Flat out: 64 users who each send the next view the moment the last one answers, for 30 s.
// A view is HLD01's: which rooms are free for an hour on 9 November 2026 (a Postgres query).
// The requests per second this reaches is the setup's capacity on this machine.
import http from 'k6/http';
import {check} from 'k6';

export const options = {
	scenarios: {
		flat_out: {executor: 'constant-vus', vus: 64, duration: '30s'},
	},
	summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
	const h = String(9 + (__ITER % 8)).padStart(2, '0');
	const next = String(10 + (__ITER % 8)).padStart(2, '0');
	const res = http.get(`http://lb/rooms/free?start=2026-11-09T${h}:00&end=2026-11-09T${next}:00&people=4`, {timeout: '5s'});
	check(res, {'status 200': (r) => r.status === 200});
}
