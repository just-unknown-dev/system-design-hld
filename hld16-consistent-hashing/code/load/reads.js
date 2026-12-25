// The day view at peak: RATE requests a second arriving at random moments, for DURATION (an "open" load: new requests
// keep coming whether or not the last ones were answered). Each request asks for one of the 2,400 answers (240 days ×
// groups of 1 to 10 people), every answer equally likely: the same answers in the same order in every run (a fixed
// pseudo-random sequence), so the routings are compared on exactly the same traffic.
import http from 'k6/http';
import exec from 'k6/execution';
import {randomSeed, sleep} from 'k6';

randomSeed(16);
const RATE = Number(__ENV.RATE || 100);
const MAX_VUS = Number(__ENV.MAX_VUS || 2000);
const DAYS = 240, PEOPLE = 10;
const FIRST = Date.UTC(2026, 10, 2); // 2 November 2026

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

// Request i's answer: a well-mixed number from i (the same for request i in every run), then day and group size.
function pick(i) {
	let x = Math.imul(i + 1, 2654435761) >>> 0;
	x = Math.imul(x ^ (x >>> 16), 2246822507) >>> 0;
	x = Math.imul(x ^ (x >>> 13), 3266489909) >>> 0;
	return ((x ^ (x >>> 16)) >>> 0) % (DAYS * PEOPLE); // >>> 0: unsigned, so never negative
}

export default function () {
	sleep(-Math.log(1 - Math.random()) * 0.5);
	const n = pick(exec.scenario.iterationInTest);
	const day = new Date(FIRST + Math.floor(n / PEOPLE) * 86400000).toISOString().slice(0, 10);
	http.get(`http://app:8000/day?date=${day}&people=${(n % PEOPLE) + 1}`, {timeout: '60s'});
}
