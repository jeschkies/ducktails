// Throughput and latency for one read path.
//
//   k6 run -e TARGET=http://localhost:3101 -e SHAPE=line_filter query.js
//
// One shape per run, because a mixed run reports an average nobody can act on:
// ducktails' own benchmarks differ threefold between shapes, so a single number
// would hide which engine is good at what.
//
// `lines_scanned` is a counter of how many lines the query reads, taken from
// Loki's own `stats.totalLinesProcessed` for that query and window and baked in
// below. Both engines read the same chunks for the same query, so the volume is
// a property of the data; ducktails reports zeros until it collects statistics
// of its own, so self-reporting is not an option. k6 reports a counter's rate
// per second, which is the throughput figure that matters: lines a second.

import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const linesScanned = new Counter('lines_scanned');
const queryDuration = new Trend('query_duration', true);

// Filled in by run.sh from a calibration pass against path A.
const LINES_PER_QUERY = Number(__ENV.LINES_PER_QUERY || 0);

// The corpus is Loki's own generator: stream labels are cluster, namespace,
// service, pod, container, env, region, datacenter and service_name, and the
// lines come in several formats, logfmt among them. `{env="prod"}` is a third of
// it, and the same selector is used by every shape so that only the pipeline
// differs between them.
const SELECTOR = __ENV.SELECTOR || '{env="prod"}';
const SHAPES = {
  selector: SELECTOR,
  line_filter: `${SELECTOR} |= "error"`,
  // What Loki's own benchmark suite asks of this data.
  logfmt_filter: `${SELECTOR} | logfmt | level="error"`,
  count_over_time: `count_over_time(${SELECTOR}[5m])`,
  sum_by: `sum by (env) (count_over_time(${SELECTOR} | logfmt [5m]))`,
};

const shape = __ENV.SHAPE || 'line_filter';
const query = SHAPES[shape];
if (!query) {
  throw new Error(`unknown shape ${shape}: one of ${Object.keys(SHAPES).join(', ')}`);
}

export const options = {
  scenarios: {
    // Open loop: push a request rate upward and watch where latency climbs and
    // iterations start being dropped. That point is the throughput, where a
    // closed loop would only ever report "as fast as it went".
    saturate: {
      executor: 'ramping-arrival-rate',
      startRate: Number(__ENV.START_RATE || 1),
      timeUnit: '1s',
      preAllocatedVUs: Number(__ENV.VUS || 32),
      maxVUs: Number(__ENV.MAX_VUS || 256),
      stages: [
        { target: Number(__ENV.START_RATE || 1), duration: __ENV.WARMUP || '15s' },
        { target: Number(__ENV.PEAK_RATE || 32), duration: __ENV.RAMP || '60s' },
        { target: Number(__ENV.PEAK_RATE || 32), duration: __ENV.HOLD || '60s' },
      ],
    },
  },
  thresholds: {
    // A run with errors in it is not a measurement.
    http_req_failed: ['rate==0'],
  },
  // The warm-up stage is discarded by run.sh, which reads the summary of the
  // hold stage from the time series rather than the whole run.
  discardResponseBodies: false,
};

// The corpus is a *fixed historical window*: `pkg/logql/bench` writes 24 hours
// from 2024-01-01, with ten times the density at 10:00 and 15:00. Querying `now`
// would measure two engines agreeing that there is no data.
const START = Number(__ENV.START || 1704067200); // 2024-01-01T00:00:00Z
const END = Number(__ENV.END || 1704153600); // 2024-01-02T00:00:00Z

export default function () {
  // Nanoseconds, as a string: Loki reads an integer timestamp as nanoseconds,
  // and a path with no frontend in front of it (which turns seconds into the
  // nanoseconds the querier wants) would otherwise read 1970. Appending to the
  // text keeps the digits exact, where a float would not.
  const start = `${START}000000000`;
  const end = `${END}000000000`;

  const url =
    `${__ENV.TARGET}/loki/api/v1/query_range?` +
    `query=${encodeURIComponent(query)}` +
    `&start=${start}&end=${end}&limit=${__ENV.LIMIT || 1000}&step=60`;

  const response = http.get(url, { tags: { shape } });

  check(response, {
    'answered 200': (r) => r.status === 200,
    'answered with data': (r) => {
      if (r.status !== 200) return false;
      try {
        return JSON.parse(r.body).status === 'success';
      } catch {
        return false;
      }
    },
  });

  queryDuration.add(response.timings.duration, { shape });
  if (response.status === 200) {
    linesScanned.add(LINES_PER_QUERY, { shape });
  }
}

// `--summary-export` is gone in current k6; this is the replacement, and it puts
// the summary on stdout where `run.sh` reads it.
export function handleSummary(data) {
  return { stdout: JSON.stringify(data) };
}
