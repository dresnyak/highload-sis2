import exec from 'k6/execution';
import { TARGET_RPS, PRE_VUS, MAX_VUS } from './config.js';

const sec = (s) => {
  const m = String(s).match(/^(\d+)(s|m)$/);
  if (!m) throw new Error(`duration ${s}: use e.g. 90s or 10m`);
  return Number(m[1]) * (m[2] === 'm' ? 60 : 1);
};

export function loadProfile(execFn) {
  const ramp = __ENV.RAMP || '2m';
  const steady = __ENV.STEADY || '10m';
  const down = __ENV.DOWN || '1m';
  const scenarios = {
    rampup: {
      executor: 'ramping-arrival-rate', exec: execFn, startRate: 10, timeUnit: '1s',
      preAllocatedVUs: Math.ceil(PRE_VUS / 2), maxVUs: MAX_VUS,
      stages: [{ target: TARGET_RPS, duration: ramp }],
    },
    steady: {
      executor: 'constant-arrival-rate', exec: execFn, rate: TARGET_RPS, timeUnit: '1s',
      duration: steady, startTime: ramp, preAllocatedVUs: PRE_VUS, maxVUs: MAX_VUS,
    },
    rampdown: {
      executor: 'ramping-arrival-rate', exec: execFn, startRate: TARGET_RPS, timeUnit: '1s',
      startTime: `${sec(ramp) + sec(steady)}s`, preAllocatedVUs: Math.ceil(PRE_VUS / 2), maxVUs: MAX_VUS,
      stages: [{ target: 10, duration: down }],
    },
  };
  return { scenarios, steadySeconds: sec(steady) };
}

export function stepProfile(execFn, steps, hold) {
  const stages = [];
  const bounds = [];
  let t = 0;
  for (const s of steps) {
    stages.push({ target: s.rps, duration: s.ramp || '10s' }, { target: s.rps, duration: s.hold || hold });
    t += sec(s.ramp || '10s') + sec(s.hold || hold);
    bounds.push([t, s.label || String(s.rps)]);
  }
  const scenario = {
    executor: 'ramping-arrival-rate', exec: execFn, startRate: steps[0].rps, timeUnit: '1s',
    preAllocatedVUs: PRE_VUS, maxVUs: MAX_VUS, stages,
  };
  const tagStep = (tagName) => {
    const elapsed = (Date.now() - exec.scenario.startTime) / 1000;
    const b = bounds.find(([end]) => elapsed < end) || bounds[bounds.length - 1];
    exec.vu.metrics.tags[tagName] = b[1];
  };
  return { scenario, labels: bounds.map(([, l]) => l), tagStep };
}
