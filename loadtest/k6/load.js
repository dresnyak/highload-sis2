import { restIteration } from './lib/rest.js';
import { loadProfile } from './lib/profiles.js';
import { nfrThresholds, makeSummary } from './lib/summary.js';

const { scenarios, steadySeconds } = loadProfile('run');

export const options = {
  insecureSkipTLSVerify: true,
  scenarios,
  thresholds: nfrThresholds('rest', 'scenario:steady', steadySeconds),
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export function run() { restIteration(); }

export const handleSummary = makeSummary('load', 'rest', { steady: { tag: 'scenario:steady', seconds: steadySeconds } });
