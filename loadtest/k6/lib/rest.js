import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';
import { BASE_URL, pickOp, pickUser, seededTaskId } from './config.js';
import { token } from './jwt.js';
import { remember, takeForPatch, takeForDelete } from './pool.js';

export const opCounters = {
  list: new Counter('op_list'),
  get: new Counter('op_get'),
  create: new Counter('op_create'),
  patch: new Counter('op_patch'),
  delete: new Counter('op_delete'),
};
export const patchConflicts = new Counter('patch_conflicts');

const TIMEOUT = '2s';
const STATUSES = ['planned', 'in_progress', 'completed'];

function params(userId, op, extra = {}, discard = false) {
  return {
    headers: { Authorization: `Bearer ${token(userId)}`, 'Content-Type': 'application/json', ...extra },
    tags: { op, name: op },
    timeout: TIMEOUT,
    responseType: discard ? 'none' : 'text',
  };
}

export function pickOwnOp() {
  let op = pickOp();
  let own = null;
  if (op === 'patch') own = takeForPatch();
  if (op === 'delete') own = takeForDelete();
  if ((op === 'patch' || op === 'delete') && !own) op = 'create';
  return { op, own };
}

export function restIteration() {
  const { op, own } = pickOwnOp();
  const userId = pickUser();
  opCounters[op].add(1);

  switch (op) {
    case 'list': {
      const res = http.get(`${BASE_URL}/v1/tasks?sort=priority&limit=50`, params(userId, 'list', {}, true));
      check(res, { 'list: 200': (r) => r.status === 200 });
      break;
    }
    case 'get': {
      const res = http.get(`${BASE_URL}/v1/tasks/${seededTaskId(userId)}`, params(userId, 'get', {}, true));
      check(res, { 'get: 200': (r) => r.status === 200 });
      break;
    }
    case 'create': {
      const body = JSON.stringify({
        title: `k6 task ${Date.now()}`, description: 'created by k6', priority: Math.floor(Math.random() * 4),
      });
      const res = http.post(`${BASE_URL}/v1/tasks`, body, params(userId, 'create', { 'Idempotency-Key': uuidv4() }));
      if (check(res, { 'create: 201': (r) => r.status === 201 })) {
        const t = res.json();
        remember({ userId, id: t.id, version: t.version });
      }
      break;
    }
    case 'patch': {
      const p = params(own.userId, 'patch', { 'If-Match': `"${own.version}"` });
      p.responseCallback = http.expectedStatuses(200, 412);
      const res = http.patch(`${BASE_URL}/v1/tasks/${own.id}`,
        JSON.stringify({ status: STATUSES[Math.floor(Math.random() * 3)] }), p);
      if (res.status === 200) own.version = res.json().version;
      if (res.status === 412) patchConflicts.add(1);
      check(res, { 'patch: 200 or 412': (r) => r.status === 200 || r.status === 412 });
      break;
    }
    case 'delete': {
      const res = http.del(`${BASE_URL}/v1/tasks/${own.id}`, null, params(own.userId, 'delete'));
      check(res, { 'delete: 204': (r) => r.status === 204 });
      break;
    }
  }
}
