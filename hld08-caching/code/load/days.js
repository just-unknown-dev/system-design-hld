// The day view for one of the 20 weekdays of November 2026, RATE requests a second arriving at random moments, for
// DURATION (an "open" load: new requests keep coming whether or not the last ones were answered).
// Which day each request asks for is a fixed pseudo-random sequence (the same days in the same order every run), and
// each request starts at its turn plus a random wait (0.5 s on average, seeded), so arrivals bunch up like real traffic.
// Keys: 20 different answers, so a cache with a long TTL answers almost everything after the first 20 misses.
import http from 'k6/http';
import exec from 'k6/execution';
import {randomSeed, sleep} from 'k6';

randomSeed(8);
const RATE = Number(__ENV.RATE || 60);
const MAX_VUS = Number(__ENV.MAX_VUS || 2000);
const DAYS = ['11-02', '11-03', '11-04', '11-05', '11-06', '11-09', '11-10', '11-11', '11-12', '11-13',
	'11-16', '11-17', '11-18', '11-19', '11-20', '11-23', '11-24', '11-25', '11-26', '11-27'];

export const options = {
	scenarios: {
		open: {
			executor: 'constant-arrival-rate',
			rate: RATE,
			timeUnit: '1s',
			duration: __ENV.DURATION || '60s',
			preAllocatedVUs: Math.min(MAX_VUS, RATE * 4), // ready before they're needed: k6 skips a request when no VU is free
			maxVUs: MAX_VUS,
		},
	},
	summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'max'],
};

const pick = (i) => (Math.imul(i + 1, 2654435761) >>> 0) % DAYS.length; // the same "random" day for request i, every run

export default function () {
	sleep(-Math.log(1 - Math.random()) * 0.5);
	const day = DAYS[pick(exec.scenario.iterationInTest)];
	http.get(`http://app:8000/day?date=2026-${day}&people=4`, {timeout: '30s'});
}
