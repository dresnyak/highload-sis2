import { restIteration } from './lib/rest.js';
import { grpcIteration } from './lib/grpc.js';
import { stepProfile } from './lib/profiles.js';
import { stepThresholds, makeSummary } from './lib/summary.js';

const PROTOCOL = __ENV.PROTOCOL || 'rest';
const BASE = Number(__ENV.BASE_RPS || 500);
const PEAK = Number(__ENV.PEAK_RPS || 4000);
const steps = [
  { rps: BASE, ramp: '1s', hold: '1m', label: '1_before' },
  { rps: PEAK, ramp: '10s', hold: '1m', label: '2_spike' },
  { rps: BASE, ramp: '10s', hold: '30s', label: '3_recovery_0-40s' },
  { rps: BASE, ramp: '1s', hold: '150s', label: '4_recovery_40s-3m' },
];
const { scenario, labels, tagStep } = stepProfile('run', steps, '1m');

export const options = {
  insecureSkipTLSVerify: true,
  scenarios: { spike: scenario },
  thresholds: stepThresholds(PROTOCOL, 'phase', labels),
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export function run() {
  tagStep('phase');
  if (PROTOCOL === 'grpc') grpcIteration(); else restIteration();
}

export const handleSummary = makeSummary('spike', PROTOCOL, { breakdown: 'phase' });
