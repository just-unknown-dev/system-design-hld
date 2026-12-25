// The change request's traffic: 95 % reads, 5 % writes, flat out. VUS people, each asking again as soon as they get
// an answer (a "closed" load: it measures how much the system can take), for DURATION.
// A read is the day view (which rooms are free in each hour of one of the 20 weekdays of November 2026: one Postgres
// query over 10,058 bookings, HLD04's busiest read). A write is one new booking, always for a room and an hour nobody
// else has (lane LANE), so writes never clash. Which requests are writes, and which day a read asks for, is a fixed
// pseudo-random sequence: the same in every run.
import http from 'k6/http';
import exec from 'k6/execution';

const VUS = Number(__ENV.VUS || 24);
const LANE = Number(__ENV.LANE || 1);
const WRITE_PCT = Number(__ENV.WRITE_PCT || 5);
const DAYS = ['11-02', '11-03', '11-04', '11-05', '11-06', '11-09', '11-10', '11-11', '11-12', '11-13',
	'11-16', '11-17', '11-18', '11-19', '11-20', '11-23', '11-24', '11-25', '11-26', '11-27'];

export const options = {
	scenarios: {
		flat: {executor: 'constant-vus', vus: VUS, duration: __ENV.DURATION || '20s'},
	},
	summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'max'],
	// so the summary also has reads and writes on their own
	thresholds: {'http_req_duration{kind:read}': ['max>=0'], 'http_req_duration{kind:write}': ['max>=0']},
};

const hash = (i, salt) => (Math.imul(i + 1, 2654435761) ^ Math.imul(salt, 40503)) >>> 0;

export default function () {
	const vu = exec.vu.idInTest, i = exec.vu.iterationInScenario;
	if (hash(vu * 100003 + i, 7) % 100 < WRITE_PCT) {
		const n = LANE * 10000000 + vu * 100000 + i;              // a slot nobody else gets (common.py: slot)
		const start = new Date(Date.UTC(2030, 0, 1) + Math.floor(n / 98) * 3600e3);
		const end = new Date(start.getTime() + 3600e3);
		const body = JSON.stringify({
			person: `k6-${LANE}-${vu}`, room: `room-${String(1 + (n % 98)).padStart(3, '0')}`,
			start: start.toISOString().slice(0, 16), end: end.toISOString().slice(0, 16),
		});
		http.post('http://app:8000/bookings', body, {headers: {'Content-Type': 'application/json'}, tags: {kind: 'write'},
			timeout: '30s'});
	} else {
		const day = DAYS[hash(vu * 100003 + i, 11) % DAYS.length];
		http.get(`http://app:8000/day?date=2026-${day}&people=4`, {tags: {kind: 'read'}, timeout: '30s'});
	}
}
