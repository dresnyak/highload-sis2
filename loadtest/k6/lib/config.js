export const NFR = {
  rps: 2000,
  rpsTolerance: 0.98,
  readShare: 0.8,
  users: 1000000,
  p99Ms: 100,
  errorRate: 0.001,
};

export const TARGET_RPS = Number(__ENV.TARGET_RPS || NFR.rps);
export const USERS = Number(__ENV.USERS || NFR.users);
export const TASKS_PER_USER = Number(__ENV.TASKS_PER_USER || 10);
export const BASE_URL = __ENV.BASE_URL || 'http://nginx:8080';
export const GRPC_ADDR = __ENV.GRPC_ADDR || 'nginx:9090';
export const GRPC_PLAINTEXT = (__ENV.GRPC_PLAINTEXT || 'true') === 'true';
export const JWT_SECRET = __ENV.JWT_SECRET || 'change-me-dev-secret';

export const MIX = [
  ['list', 0.56],
  ['get', 0.24],
  ['create', 0.16],
  ['patch', 0.03],
  ['delete', 0.01],
];

export function pickOp() {
  let r = Math.random();
  for (const [op, share] of MIX) {
    if (r < share) return op;
    r -= share;
  }
  return MIX[0][0];
}

export function pickUser() {
  return 1 + Math.floor(Math.random() * USERS);
}

export function seededTaskId(u) {
  return (u - 1) * TASKS_PER_USER + 1 + Math.floor(Math.random() * TASKS_PER_USER);
}

export const PRE_VUS = Number(__ENV.PRE_VUS || 300);
export const MAX_VUS = Number(__ENV.MAX_VUS || 500);
