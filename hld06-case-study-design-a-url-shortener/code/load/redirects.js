// Clicks on short links: RATE a second for DURATION, arriving at random moments whether or not the last ones were
// answered (an "open" load, like real people clicking).
// Which link each click goes to comes from a list made by traffic.py (seeded, so every run sends the same clicks):
// a few links get most of the clicks (a Zipf curve: the 2nd most popular link gets 1/2 as many as the 1st, the 10th 1/10).
// Each click is a redirect: we check the 302 and its Location, and don't follow it.
import http from 'k6/http';
import exec from 'k6/execution';
import {check, randomSeed, sleep} from 'k6';
import {SharedArray} from 'k6/data';

const CODES = new SharedArray('codes', () => open(__ENV.CLICKS_FILE || '/runs/tmp/clicks.txt').trim().split('\n'));
randomSeed(6000 + __VU); // the random waits are seeded too (each simulated person has their own sequence)
const RATE = Number(__ENV.RATE || 500);
const TARGET = __ENV.TARGET || 'http://app:8000';

export const options = {
	scenarios: {
		clicks: {
			executor: 'constant-arrival-rate',
			rate: RATE,
			timeUnit: '1s',
			duration: __ENV.DURATION || '30s',
			preAllocatedVUs: Math.min(1000, Math.ceil(RATE / 4)), // ready before they're needed: k6 skips a click when no VU is free
			maxVUs: 1000,
		},
	},
	maxRedirects: 0, // the redirect is the answer: don't follow it to the long URL
	discardResponseBodies: true,
	summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'max'],
};

export default function () {
	sleep(-Math.log(1 - Math.random()) * 0.1); // each click starts at its turn plus a random wait (0.1 s on average)
	const code = CODES[exec.scenario.iterationInTest % CODES.length];
	const res = http.get(`${TARGET}/${code}`, {timeout: '10s'});
	check(res, {'302 with a Location': (r) => r.status === 302 && !!r.headers['Location']});
}
