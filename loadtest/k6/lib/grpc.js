import grpc from 'k6/net/grpc';
import { check } from 'k6';
import { Counter, Rate } from 'k6/metrics';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';
import { GRPC_ADDR, GRPC_PLAINTEXT, pickUser, seededTaskId } from './config.js';
import { token } from './jwt.js';
import { remember } from './pool.js';
import { opCounters, patchConflicts, pickOwnOp } from './rest.js';

const client = new grpc.Client();
client.load(['/proto'], 'tasktracker/v1/task.proto');

export const grpcReqs = new Counter('grpc_reqs');
export const grpcFailed = new Rate('grpc_req_failed');

const SVC = 'tasktracker.v1.TaskService/';
const STATUSES = ['TASK_STATUS_PLANNED', 'TASK_STATUS_IN_PROGRESS', 'TASK_STATUS_COMPLETED'];
let connected = false;

function call(method, req, userId, op, expected = [grpc.StatusOK], discard = false) {
  if (!connected) {
    client.connect(GRPC_ADDR, { plaintext: GRPC_PLAINTEXT, timeout: '5s' });
    connected = true;
  }
  const res = client.invoke(SVC + method, req, {
    metadata: { authorization: `Bearer ${token(userId)}` },
    tags: { op },
    timeout: '2s',
    discardResponseMessage: discard,
  });
  grpcReqs.add(1, { op });
  grpcFailed.add(!expected.includes(res.status), { op });
  return res;
}

export function grpcIteration() {
  const { op, own } = pickOwnOp();
  const userId = pickUser();
  opCounters[op].add(1);

  switch (op) {
    case 'list': {
      const res = call('ListTasks', { sort_by: 'SORT_BY_PRIORITY', page_size: 50 }, userId, 'list', [grpc.StatusOK], true);
      check(res, { 'list: OK': (r) => r.status === grpc.StatusOK });
      break;
    }
    case 'get': {
      const res = call('GetTask', { id: seededTaskId(userId) }, userId, 'get', [grpc.StatusOK], true);
      check(res, { 'get: OK': (r) => r.status === grpc.StatusOK });
      break;
    }
    case 'create': {
      const res = call('CreateTask', {
        title: `k6 task ${Date.now()}`, description: 'created by k6',
        priority: Math.floor(Math.random() * 4), idempotency_key: uuidv4(),
      }, userId, 'create');
      if (check(res, { 'create: OK': (r) => r.status === grpc.StatusOK })) {
        remember({ userId, id: Number(res.message.id), version: Number(res.message.version) });
      }
      break;
    }
    case 'patch': {
      const res = call('UpdateTask', {
        id: own.id, expected_version: own.version, status: STATUSES[Math.floor(Math.random() * 3)],
      }, own.userId, 'patch', [grpc.StatusOK, grpc.StatusAborted]);
      if (res.status === grpc.StatusOK) own.version = Number(res.message.version);
      if (res.status === grpc.StatusAborted) patchConflicts.add(1);
      check(res, { 'patch: OK or ABORTED': (r) => r.status === grpc.StatusOK || r.status === grpc.StatusAborted });
      break;
    }
    case 'delete': {
      const res = call('DeleteTask', { id: own.id }, own.userId, 'delete');
      check(res, { 'delete: OK': (r) => r.status === grpc.StatusOK });
      break;
    }
  }
}
