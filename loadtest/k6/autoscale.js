import { restIteration } from './lib/rest.js';
import { stepProfile } from './lib/profiles.js';
import { stepThresholds, makeSummary } from './lib/summary.js';

const steps = [
  { rps: 500, ramp: '1s', hold: '3m', label: '1_500' },
  { rps: 2000, ramp: '10s', hold: '10m', label: '2_2000' },
  { rps: 3000, ramp: '10s', hold: '5m', label: '3_3000' },
  { rps: 500, ramp: '10s', hold: '3m', label: '4_500' },
];
const { scenario, labels, tagStep } = stepProfile('run', steps, '3m');

export const options = {
  insecureSkipTLSVerify: true,
  scenarios: { autoscale: scenario },
  thresholds: stepThresholds('rest', 'phase', labels),
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export function run() {
  tagStep('phase');
  restIteration();
}

export const handleSummary = makeSummary('autoscale', 'rest', { breakdown: 'phase' });
