// Bookings: RATE a second for DURATION (an "open" load: new bookings keep coming whether or not the last ones were
// answered). Booking i takes room-(i % 100 + 1) for the hour i / 100 after 2027-01-04 00:00, so no two overlap.
// SPREAD=1 (the default): each booking starts at its turn plus a random wait (0.5 s on average, seeded), so arrivals
// bunch up like real traffic. SPREAD=0: exactly on the beat (the morning burst).
import http from 'k6/http';
import exec from 'k6/execution';
import {randomSeed, sleep} from 'k6';

randomSeed(10);
const RATE = Number(__ENV.RATE || 25);
const SPREAD = (__ENV.SPREAD || '1') === '1';
const MAX_VUS = Number(__ENV.MAX_VUS || 1000);

export const options = {
	scenarios: {
		open: {
			executor: 'constant-arrival-rate',
			rate: RATE,
			timeUnit: '1s',
			duration: __ENV.DURATION || '30s',
			preAllocatedVUs: Math.min(MAX_VUS, Math.max(50, RATE)), // ready before they're needed
			maxVUs: MAX_VUS,
		},
	},
	summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'max'],
};

const iso = (ms) => new Date(ms).toISOString().slice(0, 16);

export default function () {
	if (SPREAD) sleep(-Math.log(1 - Math.random()) * 0.5);
	const i = exec.scenario.iterationInTest;
	const start = Date.UTC(2027, 0, 4) + Math.floor(i / 100) * 3600e3;
	const body = JSON.stringify({
		room: `room-${String((i % 100) + 1).padStart(3, '0')}`,
		start: iso(start), end: iso(start + 3600e3),
		person: `guest-${i}`, email: `guest-${i}@example.com`,
	});
	http.post('http://app:8000/bookings', body, {headers: {'Content-Type': 'application/json'}, timeout: '30s'});
}
