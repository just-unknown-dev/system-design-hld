// HLD09: VUS people (8) asking the app for profile photos, each asking again the moment they're answered.
//   MODE=db   GET /users/<id>/photo?from=db  the app reads the photo's bytes from Postgres and sends them
//   MODE=url  GET /users/<id>/photo          the app looks up the name and answers 302 (a redirect to the CDN);
//                                            the redirect isn't followed: this times the app alone
import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';

const MODE = __ENV.MODE || 'db';
const USERS = Number(__ENV.USERS || 1000);

export const options = {
  vus: Number(__ENV.VUS || 8),
  duration: __ENV.DURATION || '20s',
  maxRedirects: 0,
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const user = ((exec.scenario.iterationInTest * 7919) % USERS) + 1;   // every user in turn, in a scrambled order
  const res = http.get(`http://app:8000/users/${user}/photo${MODE === 'db' ? '?from=db' : ''}`, { tags: { name: MODE } });
  check(res, { answered: (r) => r.status === (MODE === 'db' ? 200 : 302) });
}
