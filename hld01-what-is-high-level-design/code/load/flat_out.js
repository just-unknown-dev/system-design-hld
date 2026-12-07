// Flat out: 64 users who each send the next view the moment the last one answers, for 30 s.
// The requests per second this reaches is the setup's capacity on this machine.
import {view, TRENDS} from './views.js';

export const options = {
	scenarios: {
		flat_out: {executor: 'constant-vus', vus: 64, duration: '30s'},
	},
	summaryTrendStats: TRENDS,
};

export default view;
