// The outage: 100 views a second for 40 s. run_experiments.py kills copy app-1 at 10 s
// and starts it again at 25 s; every request's result is saved (--out csv) to count the failures.
import {view, TRENDS} from './views.js';

export const options = {
	scenarios: {
		outage: {executor: 'constant-arrival-rate', rate: 100, timeUnit: '1s', duration: '40s', preAllocatedVUs: 50, maxVUs: 400},
	},
	summaryTrendStats: TRENDS,
};

export default view;
