// People using the site: each one logs in once, then opens a page that needs the login (/me) every 200 ms.
// A page that answers 401 "please log in" means this user was logged out: they log in again and carry on.
//   USERS (default 60) people, for DURATION (default 30s).
import http from 'k6/http';
import {sleep} from 'k6';
import {Counter} from 'k6/metrics';

const loggedOut = new Counter('logged_out');
const served = new Counter('served'); // tagged with the copy that answered (X-Served-By)

export const options = {
	scenarios: {
		users: {executor: 'constant-vus', vus: Number(__ENV.USERS || 60), duration: __ENV.DURATION || '30s'},
	},
	noCookiesReset: true, // each user keeps their cookies from one page to the next, like a browser
	summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
};

function login() {
	http.post('http://lb/login', JSON.stringify({user: `user-${__VU}`}), {
		headers: {'Content-Type': 'application/json'},
		tags: {page: 'login', user: `${__VU}`},
	});
}

export default function () {
	if (__ITER === 0) login();
	const res = http.get('http://lb/me', {tags: {page: 'me', user: `${__VU}`}, timeout: '5s'});
	served.add(1, {copy: res.headers['X-Served-By'] || 'none'});
	if (res.status === 401) {
		loggedOut.add(1);
		login();
	}
	sleep(0.2);
}
