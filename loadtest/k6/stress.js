import { restIteration } from './lib/rest.js';
import { grpcIteration } from './lib/grpc.js';
import { stepProfile } from './lib/profiles.js';
import { stepThresholds, makeSummary } from './lib/summary.js';

const PROTOCOL = __ENV.PROTOCOL || 'rest';
const HOLD = __ENV.HOLD || '3m';
const steps = (__ENV.STEPS || '500,1000,2000,3000,4000,6000').split(',').map((r) => ({ rps: Number(r) }));
const { scenario, labels, tagStep } = stepProfile('run', steps, HOLD);

export const options = {
  insecureSkipTLSVerify: true,
  scenarios: { stress: scenario },
  thresholds: stepThresholds(PROTOCOL, 'stage', labels),
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export function run() {
  tagStep('stage');
  if (PROTOCOL === 'grpc') grpcIteration(); else restIteration();
}

export const handleSummary = makeSummary('stress', PROTOCOL, { breakdown: 'stage' });
