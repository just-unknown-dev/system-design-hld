// USERS people, each sending the next request the moment the last one is answered, for DURATION (a "closed" load:
// there are never more than USERS requests in the system). Little's law: in the system = throughput x time each.
// A request is the day view: which of the office's 100 rooms are free in each hour of one working day (a Postgres
// query), the 20 weekdays from 2 November 2026 in turn. Each request is a new connection, so the ones that arrive while the worker is busy wait in line.
import http from 'k6/http';

const DAYS = ['11-02', '11-03', '11-04', '11-05', '11-06', '11-09', '11-10', '11-11', '11-12', '11-13',
	'11-16', '11-17', '11-18', '11-19', '11-20', '11-23', '11-24', '11-25', '11-26', '11-27'];

export const options = {
	scenarios: {
		closed: {executor: 'constant-vus', vus: Number(__ENV.USERS || 1), duration: __ENV.DURATION || '20s'},
	},
	summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'max'],
};

export default function () {
	http.get(`http://app:8000/day?date=2026-${DAYS[__ITER % 20]}&people=4`, {headers: {Connection: 'close'}, timeout: '30s'});
}
