// The estimate's peak, for real: 35 views a second for one minute, arriving on schedule
// (an open model: new requests keep coming even if the server slows down).
import {view, TRENDS} from './views.js';

export const options = {
	scenarios: {
		peak: {executor: 'constant-arrival-rate', rate: 35, timeUnit: '1s', duration: '60s', preAllocatedVUs: 20, maxVUs: 200},
	},
	summaryTrendStats: TRENDS,
};

export default view;
