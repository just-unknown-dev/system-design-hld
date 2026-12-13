// What a shared session store costs: 300 logged-in page views a second for 30 s, arriving on schedule.
// Run once with SESSIONS=memory and once with SESSIONS=redis, one copy, and compare the times.
import http from 'k6/http';
import {check} from 'k6';

export const options = {
	scenarios: {
		views: {executor: 'constant-arrival-rate', rate: 300, timeUnit: '1s', duration: '30s', preAllocatedVUs: 20, maxVUs: 100},
	},
	noCookiesReset: true,
	// Report the page views' times on their own (the logins are left out).
	thresholds: {'http_req_duration{page:me}': ['max>=0']},
	summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
	if (__ITER === 0) {
		http.post('http://lb/login', JSON.stringify({user: `user-${__VU}`}), {headers: {'Content-Type': 'application/json'}, tags: {page: 'login'}});
	}
	const res = http.get('http://lb/me', {tags: {page: 'me'}});
	check(res, {'logged in (200)': (r) => r.status === 200});
}
