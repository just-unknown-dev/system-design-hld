// Page views at RATE a second (random moments, as open.js) for DURATION, against the page that needs dep-a, dep-b
// and dep-c. DEPS picks which ones it needs ("a" or "a,b,c"); SPARE=1 lets it ask a spare copy when one fails.
// A page "works" if it answers 200.
import http from 'k6/http';
import {sleep} from 'k6';

const RATE = Number(__ENV.RATE || 400);

export const options = {
	scenarios: {
		pages: {
			executor: 'constant-arrival-rate',
			rate: RATE,
			timeUnit: '1s',
			duration: __ENV.DURATION || '150s',
			preAllocatedVUs: Math.ceil(RATE * 0.2) + 20,
			maxVUs: 600,
		},
	},
	summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
	sleep(-Math.log(1 - Math.random()) * 0.1);
	http.get(`http://front:8000/page?deps=${__ENV.DEPS || 'a,b,c'}&spare=${__ENV.SPARE || '0'}`, {timeout: '10s'});
}
