import { grpcIteration } from './lib/grpc.js';
import { loadProfile } from './lib/profiles.js';
import { nfrThresholds, makeSummary } from './lib/summary.js';

const { scenarios, steadySeconds } = loadProfile('run');

export const options = {
  insecureSkipTLSVerify: true,
  scenarios,
  thresholds: nfrThresholds('grpc', 'scenario:steady', steadySeconds),
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export function run() { grpcIteration(); }

export const handleSummary = makeSummary('grpc-load', 'grpc', { steady: { tag: 'scenario:steady', seconds: steadySeconds } });
