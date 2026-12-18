// Fills the cache before a measured run, like a cache that has been running a while: exactly every click in
// CLICKS_FILE, sent by USERS people who each click again the moment their redirect arrives (nothing is skipped).
import http from 'k6/http';
import exec from 'k6/execution';
import {SharedArray} from 'k6/data';

const CODES = new SharedArray('codes', () => open(__ENV.CLICKS_FILE || '/runs/tmp/warm.txt').trim().split('\n'));
const TARGET = __ENV.TARGET || 'http://app:8000';

export const options = {
	scenarios: {
		warm: {executor: 'shared-iterations', vus: Number(__ENV.USERS || 32), iterations: CODES.length, maxDuration: '10m'},
	},
	maxRedirects: 0,
	discardResponseBodies: true,
};

export default function () {
	http.get(`${TARGET}/${CODES[exec.scenario.iterationInTest]}`, {timeout: '10s'});
}
