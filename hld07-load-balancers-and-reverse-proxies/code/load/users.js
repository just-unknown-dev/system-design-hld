// USERS people (u0001, u0002, ...), each asking for one page with ?user=<their id>, once. Each line of k6's log says
// which copy answered which user: with `hash $arg_user`, the same user must always land on the same copy.
import http from 'k6/http';
import exec from 'k6/execution';

const USERS = Number(__ENV.USERS || 1000);

export const options = {
	scenarios: {
		users: {executor: 'shared-iterations', vus: 10, iterations: USERS, maxDuration: '5m'},
	},
};

export default function () {
	const u = `u${String(exec.scenario.iterationInTest + 1).padStart(4, '0')}`;
	const res = http.get(`${__ENV.TARGET || 'http://lb'}/page?user=${u}`, {timeout: '30s'});
	console.log(JSON.stringify({u, s: res.status, c: res.headers['X-Served-By'] || ''}));
}
