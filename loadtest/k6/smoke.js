import { restIteration } from './lib/rest.js';
import { grpcIteration } from './lib/grpc.js';
import { NFR } from './lib/config.js';
import { makeSummary } from './lib/summary.js';

export const options = {
  scenarios: {
    rest: { executor: 'constant-arrival-rate', exec: 'rest', rate: 5, timeUnit: '1s', duration: '1m', preAllocatedVUs: 5, maxVUs: 20 },
    grpc: { executor: 'constant-arrival-rate', exec: 'grpc', rate: 5, timeUnit: '1s', duration: '1m', preAllocatedVUs: 5, maxVUs: 20 },
  },
  thresholds: {
    http_req_failed: [`rate<${NFR.errorRate}`],
    grpc_req_failed: [`rate<${NFR.errorRate}`],
    checks: ['rate>0.999'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export function rest() { restIteration(); }
export function grpc() { grpcIteration(); }

export const handleSummary = makeSummary('smoke', 'rest+grpc');
