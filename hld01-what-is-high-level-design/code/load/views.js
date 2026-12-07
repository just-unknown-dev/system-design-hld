// One "view" of the booking page: which rooms are free for an hour on 9 November 2026.
// Shared by every load test in this folder.
import http from 'k6/http';
import {check} from 'k6';

const TARGET = __ENV.TARGET || 'http://lb';

export function view() {
	const h = String(9 + (__ITER % 8)).padStart(2, '0');
	const next = String(10 + (__ITER % 8)).padStart(2, '0');
	const res = http.get(`${TARGET}/rooms/free?start=2026-11-09T${h}:00&end=2026-11-09T${next}:00&people=4`, {timeout: '5s'});
	check(res, {'status 200': (r) => r.status === 200});
}

export const TRENDS = ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'];
