// Open-loop Online Boutique load: upstream locustfile's task mix, started at a
// fixed arrival rate (k6 constant-arrival-rate) so the offered load does not
// depend on response times. Redirects are not followed: every HTTP request is
// one frontend request, as the request counts below assume.
//
// Env: TARGET (http://ip:port, or several separated by commas: each VU then
// keeps to one of them, as a client keeps to one frontend), RATE (offered HTTP
// requests/s), WARM_S, MEASURE_S, OUT (json file, or - for stdout).
import http from 'k6/http';
import exec from 'k6/execution';

const TARGETS = __ENV.TARGET.split(',');
let TARGET = TARGETS[0];
const RATE = Number(__ENV.RATE);
const WARM = Number(__ENV.WARM_S || 20);
const MEASURE = Number(__ENV.MEASURE_S || 60);
const CONTINUOUS = __ENV.OB_CONTINUOUS_LOAD === '1';
const HTTP_SUMMARY_TAG = CONTINUOUS ? 'ob_phase:main' : 'scenario:main';
let measurementStart = 0;
// PROF_S: the same load continues this long after the measured window (profiling, not in the summary)
const PROF = Number(__ENV.PROF_S || 0);
// 19 tasks make 23 requests (below), so RATE requests/s is RATE*19 tasks every
// 23 s: the offered load lands exactly on RATE.
const TASKS = RATE * 19 / 23;
const VUS = Math.max(64, Math.ceil(TASKS * 0.5));

function scenario(start, dur) {
  return {
    executor: 'constant-arrival-rate', rate: RATE * 19, timeUnit: '23s',
    duration: `${dur}s`, startTime: `${start}s`,
    preAllocatedVUs: VUS, maxVUs: VUS * 8, gracefulStop: '10s',
  };
}

export const options = {
  scenarios: CONTINUOUS ? { load: scenario(0, WARM + MEASURE) }
    : Object.assign({ warm: scenario(0, WARM), main: scenario(WARM, MEASURE) },
      PROF > 0 ? { prof: scenario(WARM + MEASURE, PROF) } : {}),
  maxRedirects: 0,
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'p(50)', 'p(90)', 'p(99)', 'p(99.9)', 'max', 'count'],
  // Submetrics appear in the summary only through thresholds.
  thresholds: {
    [`http_req_duration{${HTTP_SUMMARY_TAG}}`]: ['max>=0'],
    [`http_reqs{${HTTP_SUMMARY_TAG}}`]: ['count>=0'],
    [`http_req_failed{${HTTP_SUMMARY_TAG}}`]: ['rate>=0'],
    ...(CONTINUOUS ? {} : {
      'dropped_iterations{scenario:main}': ['count>=0'],
      'iterations{scenario:main}': ['count>=0'],
    }),
  },
};

const products = ['0PUK6V6EV0', '1YMWWN1N4O', '2ZYFJ3GM2N', '66VCHSJNUP', '6E92ZMYYFZ',
  '9SIQT8TOJO', 'L9ECAV7KIM', 'LS4PSXUNUM', 'OLJCESPC7Z'];
const currencies = ['EUR', 'USD', 'JPY', 'CAD', 'GBP', 'TRY'];
const pick = (a) => a[Math.floor(Math.random() * a.length)];
const ok = { responseCallback: http.expectedStatuses(200, 302) };
const phasedOptions = {
  warm: { ...ok, tags: { ob_phase: 'warm' } },
  main: { ...ok, tags: { ob_phase: 'main' } },
  tail: { ...ok, tags: { ob_phase: 'tail' } },
};

function requestOptions() {
  if (!CONTINUOUS) return ok;
  const now = Date.now();
  if (now < measurementStart) return phasedOptions.warm;
  return now < measurementStart + MEASURE * 1000 ? phasedOptions.main : phasedOptions.tail;
}

function index() { http.get(`${TARGET}/`, requestOptions()); }
function setCurrency() { http.post(`${TARGET}/setCurrency`, { currency_code: pick(currencies) }, requestOptions()); }
function browseProduct() { http.get(`${TARGET}/product/${pick(products)}`, requestOptions()); }
function viewCart() { http.get(`${TARGET}/cart`, requestOptions()); }
function addToCart() {
  const p = pick(products);
  http.get(`${TARGET}/product/${p}`, requestOptions());
  http.post(`${TARGET}/cart`, { product_id: p, quantity: 1 + Math.floor(Math.random() * 10) }, requestOptions());
}
function checkout() {
  addToCart();
  const y = new Date().getFullYear() + 1;
  http.post(`${TARGET}/cart/checkout`, {
    email: 'someone@example.com', street_address: '1600 Amphitheatre Parkway',
    zip_code: '94043', city: 'Mountain View', state: 'CA', country: 'United States',
    credit_card_number: '4432801561520454', credit_card_expiration_month: 1 + Math.floor(Math.random() * 12),
    credit_card_expiration_year: y + Math.floor(Math.random() * 70), credit_card_cvv: '672',
  }, requestOptions());
}

// locustfile weights: index 1, setCurrency 2, browseProduct 10, addToCart 2,
// viewCart 3, checkout 1. Requests per task 1,1,1,2,1,3: 23 per 19 tasks.
const table = [];
[[index, 1], [setCurrency, 2], [browseProduct, 10], [addToCart, 2], [viewCart, 3], [checkout, 1]]
  .forEach(([f, w]) => { for (let i = 0; i < w; i++) table.push(f); });

export default function () {
  if (CONTINUOUS && !measurementStart) measurementStart = exec.scenario.startTime + WARM * 1000;
  TARGET = TARGETS[(__VU - 1) % TARGETS.length];
  pick(table)();
}

export function handleSummary(data) {
  const m = (k) => (data.metrics[k] ? data.metrics[k].values : null);
  const out = {
    rate_rps: RATE, rate_tasks: TASKS, measure_s: MEASURE,
    dur: m(`http_req_duration{${HTTP_SUMMARY_TAG}}`),
    reqs: m(`http_reqs{${HTTP_SUMMARY_TAG}}`),
    failed: m(`http_req_failed{${HTTP_SUMMARY_TAG}}`),
    dropped: m('dropped_iterations{scenario:main}'),
    iters: m('iterations{scenario:main}'),
    vus_max: m('vus_max'),
  };
  const json = JSON.stringify(out, null, 1);
  return __ENV.OUT === '-' ? { stdout: json } : { [__ENV.OUT]: json };
}
