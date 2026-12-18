// One hot key: everyone opens the same page, by default today's day view (Monday 9 November 2026); URL_PATH picks
// another (the stampede runs use this week's view, /week?start=2026-11-09&people=4: five days in one query).
// RATE requests a second arriving at random moments, for DURATION (an "open" load). Each request starts at its turn
// plus a random wait (0.5 s on average, seeded).
import http from 'k6/http';
import {randomSeed, sleep} from 'k6';

randomSeed(8);
const RATE = Number(__ENV.RATE || 200);
const MAX_VUS = Number(__ENV.MAX_VUS || 2000);
const URL_PATH = __ENV.URL_PATH || '/day?date=2026-11-09&people=4';

export const options = {
	scenarios: {
		open: {
			executor: 'constant-arrival-rate',
			rate: RATE,
			timeUnit: '1s',
			duration: __ENV.DURATION || '45s',
			preAllocatedVUs: Math.min(MAX_VUS, RATE * 4),
			maxVUs: MAX_VUS,
		},
	},
	summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'max'],
};

export default function () {
	sleep(-Math.log(1 - Math.random()) * 0.5);
	http.get('http://app:8000' + URL_PATH, {timeout: '30s'});
}
