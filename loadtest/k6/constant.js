import { restIteration } from './lib/rest.js';
import { grpcIteration } from './lib/grpc.js';
import { TARGET_RPS, PRE_VUS, MAX_VUS } from './lib/config.js';
import { nfrThresholds, makeSummary } from './lib/summary.js';

const PROTOCOL = __ENV.PROTOCOL || 'rest';
const DURATION = __ENV.DURATION || '10m';
const seconds = Number(DURATION.replace(/[sm]$/, '')) * (DURATION.endsWith('m') ? 60 : 1);

export const options = {
  insecureSkipTLSVerify: true,
  scenarios: {
    steady: {
      executor: 'constant-arrival-rate', exec: 'run', rate: TARGET_RPS, timeUnit: '1s',
      duration: DURATION, preAllocatedVUs: PRE_VUS, maxVUs: MAX_VUS,
    },
  },
  thresholds: nfrThresholds(PROTOCOL, 'scenario:steady', seconds, false),
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export function run() {
  if (PROTOCOL === 'grpc') grpcIteration(); else restIteration();
}

export const handleSummary = makeSummary(__ENV.NAME || 'constant', PROTOCOL, { steady: { tag: 'scenario:steady', seconds } });
