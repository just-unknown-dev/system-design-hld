// Requests that arrive at random moments, RATE a second on average, for DURATION: new ones keep coming whether or not
// the last ones were answered, the way real users do (an "open" load).
// Each request starts at its turn plus a random wait (exponential, 0.5 s on average), so arrivals bunch up and thin out
// like real traffic instead of ticking like a clock. The wait isn't part of a request's time.
// A request is the day view: which of the office's 100 rooms are free in each hour of one working day (a Postgres
// query), the 20 weekdays from 2 November 2026 in turn. Each request is a new connection, so the ones that arrive while the worker is busy wait in line.
import http from 'k6/http';
import {sleep} from 'k6';

const RATE = Number(__ENV.RATE || 100);

const DAYS = ['11-02', '11-03', '11-04', '11-05', '11-06', '11-09', '11-10', '11-11', '11-12', '11-13',
	'11-16', '11-17', '11-18', '11-19', '11-20', '11-23', '11-24', '11-25', '11-26', '11-27'];

export const options = {
	scenarios: {
		open: {
			executor: 'constant-arrival-rate',
			rate: RATE,
			timeUnit: '1s',
			duration: __ENV.DURATION || '30s',
			preAllocatedVUs: Math.min(Number(__ENV.MAX_VUS || 1000), RATE * 10), // ready before they're needed: k6 skips a request when no VU is free
			maxVUs: Number(__ENV.MAX_VUS || 1000),
		},
	},
	summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'max'],
};

export default function () {
	sleep(-Math.log(1 - Math.random()) * 0.5);
	http.get(`http://app:8000/day?date=2026-${DAYS[__ITER % 20]}&people=4`, {headers: {Connection: 'close'}, timeout: '30s'});
}
