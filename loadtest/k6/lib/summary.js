import { textSummary } from 'https://jslib.k6.io/k6-summary/0.1.0/index.js';
import { NFR, TARGET_RPS, USERS, MIX } from './config.js';

const OPS = MIX.map(([op]) => op);

export function metricNames(protocol) {
  return protocol === 'grpc'
    ? { duration: 'grpc_req_duration', failed: 'grpc_req_failed', reqs: 'grpc_reqs' }
    : { duration: 'http_req_duration', failed: 'http_req_failed', reqs: 'http_reqs' };
}

export function stepThresholds(protocol, tagName, values) {
  const m = metricNames(protocol);
  const th = {};
  for (const v of values) {
    th[`${m.duration}{${tagName}:${v}}`] = [{ threshold: `p(99)<${NFR.p99Ms}`, abortOnFail: false }];
    th[`${m.failed}{${tagName}:${v}}`] = [{ threshold: `rate<${NFR.errorRate}`, abortOnFail: false }];
  }
  return th;
}

export function nfrThresholds(protocol, tag, steadySeconds, abortOnFail = false) {
  const m = metricNames(protocol);
  const t = (expr) => [{ threshold: expr, abortOnFail }];
  const th = {
    [`${m.duration}{${tag}}`]: t(`p(99)<${NFR.p99Ms}`),
    [`${m.failed}{${tag}}`]: t(`rate<${NFR.errorRate}`),
    [`dropped_iterations{${tag}}`]: t('count<1'),
    [`checks{${tag}}`]: t('rate>0.999'),
  };
  if (steadySeconds > 0) {
    th[`${m.reqs}{${tag}}`] = t(`count>=${Math.ceil(TARGET_RPS * NFR.rpsTolerance * steadySeconds)}`);
  }
  for (const op of OPS) {
    th[`${m.duration}{${tag},op:${op}}`] = t(`p(99)<${NFR.p99Ms}`);
    th[`${m.failed}{${tag},op:${op}}`] = t(`rate<${NFR.errorRate}`);
  }
  return th;
}

const fmt = (v, d = 2) => (v === undefined || v === null || Number.isNaN(v) ? '—' : Number(v).toFixed(d));
const mark = (ok) => (ok ? 'выполнено' : 'не выполнено');

function metric(data, name) {
  return data.metrics[name] || null;
}

function thresholdOk(data, name) {
  const m = metric(data, name);
  if (!m || !m.thresholds) return undefined;
  return Object.values(m.thresholds).every((t) => t.ok);
}

function opMix(data) {
  const counts = {};
  let total = 0;
  for (const op of OPS) {
    counts[op] = (metric(data, `op_${op}`) || { values: { count: 0 } }).values.count;
    total += counts[op];
  }
  return { counts, total };
}

function runConfig() {
  return [
    `- машина: ${__ENV.MACHINE || 'не указана (MACHINE)'}`,
    `- экземпляров task-service: ${__ENV.TASK_SERVICE_REPLICAS || '?'}`,
    `- CACHE_ENABLED: ${__ENV.CACHE_ENABLED || '?'}`,
    `- данные: ${USERS} пользователей × ${__ENV.TASKS_PER_USER || 10} задач`,
    `- целевой RPS: ${TARGET_RPS}`,
    `- образы: grafana/k6:2.3.0, postgres:16-alpine (primary + streaming replica), redis:7-alpine, nginx:1.28-alpine`,
  ].join('\n');
}

function nfrTable(data, protocol, tag, steadySeconds) {
  const m = metricNames(protocol);
  const reqs = metric(data, `${m.reqs}{${tag}}`);
  const dur = metric(data, `${m.duration}{${tag}}`);
  const failed = metric(data, `${m.failed}{${tag}}`);
  const dropped = metric(data, `dropped_iterations{${tag}}`);
  const rps = reqs ? reqs.values.count / steadySeconds : NaN;
  const { counts, total } = opMix(data);
  const readShare = total ? (counts.list + counts.get) / total : NaN;
  const createOfWrites = total ? counts.create / (counts.create + counts.patch + counts.delete) : NaN;
  const errRate = failed ? failed.values.rate : NaN;
  const p99 = dur ? dur.values['p(99)'] : NaN;
  const rows = [
    ['NFR-1', `${TARGET_RPS} RPS (≥ ${TARGET_RPS * NFR.rpsTolerance})`, `${fmt(rps, 0)} RPS, dropped_iterations = ${dropped ? dropped.values.count : 0}`,
      thresholdOk(data, `${m.reqs}{${tag}}`) && thresholdOk(data, `dropped_iterations{${tag}}`) !== false],
    ['NFR-2', '80% чтение / 20% запись, 80% записи — создание', `${fmt(readShare * 100, 1)}% чтение, создание ${fmt(createOfWrites * 100, 1)}% записи`,
      Math.abs(readShare - NFR.readShare) < 0.01],
    ['NFR-3', `${NFR.users} пользователей`, `${USERS} пользователей, выбор равномерно из всего диапазона`, USERS >= NFR.users],
    ['NFR-4', `p99 < ${NFR.p99Ms} мс`, `p99 = ${fmt(p99)} мс`, thresholdOk(data, `${m.duration}{${tag}}`)],
    ['NFR-5', `ошибок < ${NFR.errorRate * 100}%`, `${fmt(errRate * 100, 3)}%`, thresholdOk(data, `${m.failed}{${tag}}`)],
  ];
  let s = '| NFR | цель | получено | статус |\n|---|---|---|---|\n';
  for (const [id, goal, got, ok] of rows) s += `| ${id} | ${goal} | ${got} | ${mark(ok)} |\n`;
  s += '| NFR-6 | read-your-writes | проверяется интеграционным тестом `TestReadYourWrites` | см. `go test` |\n';
  s += `| NFR-7 | N экземпляров за балансировщиком, primary/replica | ${__ENV.TASK_SERVICE_REPLICAS || '?'} × task-service за nginx, streaming replica | см. docker-compose |\n`;
  return s;
}

function perTagTable(data, protocol, scopeTag, tagName) {
  const m = metricNames(protocol);
  const prefix = `${m.duration}{`;
  let s = `| ${tagName} | запросов | p50, мс | p95, мс | p99, мс | ошибок | p99 < ${NFR.p99Ms} |\n|---|---:|---:|---:|---:|---:|---|\n`;
  const keys = Object.keys(data.metrics).filter((k) => k.startsWith(prefix) && k.includes(`${tagName}:`) &&
    (!scopeTag || k.includes(scopeTag)));
  keys.sort((a, b) => {
    const va = a.split(`${tagName}:`)[1].replace('}', '');
    const vb = b.split(`${tagName}:`)[1].replace('}', '');
    return Number.isNaN(Number(va)) ? 0 : Number(va) - Number(vb);
  });
  for (const k of keys) {
    const v = k.split(`${tagName}:`)[1].replace('}', '').split(',')[0];
    const d = data.metrics[k].values;
    const f = metric(data, k.replace(m.duration, m.failed));
    const r = metric(data, k.replace(m.duration, m.reqs));
    s += `| ${v} | ${r ? r.values.count : '—'} | ${fmt(d['p(50)'])} | ${fmt(d['p(95)'])} | ${fmt(d['p(99)'])} | ${f ? fmt(f.values.rate * 100, 3) + '%' : '—'} | ${d['p(99)'] < NFR.p99Ms ? 'да' : 'нет'} |\n`;
  }
  return s;
}

export function makeSummary(name, protocol, { steady = null, breakdown = null } = {}) {
  return function handleSummary(data) {
    const stamp = new Date().toISOString().replace(/[:.]/g, '-').slice(0, 19);
    let md = `# k6: ${name} (${protocol})\n\n${new Date().toISOString()}\n\n## Конфигурация прогона\n\n${runConfig()}\n`;
    if (steady) {
      md += `\n## NFR → цель → получено → статус (устойчивая фаза, ${steady.seconds} с)\n\n${nfrTable(data, protocol, steady.tag, steady.seconds)}`;
      md += `\n## Латентность по операциям (устойчивая фаза)\n\n${perTagTable(data, protocol, steady.tag, 'op')}`;
    }
    if (breakdown) {
      md += `\n## По ступеням (${breakdown})\n\n${perTagTable(data, protocol, null, breakdown)}`;
    }
    const { counts, total } = opMix(data);
    md += '\n## Фактическая смесь операций (весь прогон)\n\n| op | запросов | доля |\n|---|---:|---:|\n';
    for (const op of OPS) md += `| ${op} | ${counts[op]} | ${fmt((counts[op] / total) * 100, 1)}% |\n`;
    const pc = metric(data, 'patch_conflicts');
    md += `\nPATCH с 412/ABORTED (ожидаемая гонка версий, не ошибка): ${pc ? pc.values.count : 0}\n`;
    const dropped = metric(data, 'dropped_iterations');
    md += `\ndropped_iterations за весь прогон: ${dropped ? dropped.values.count : 0}\n`;

    return {
      stdout: textSummary(data, { indent: ' ', enableColors: false }),
      [`/results/${name}-${protocol}-${stamp}.json`]: JSON.stringify(data, null, 2),
      [`/results/${name}-${protocol}-${stamp}.md`]: md,
    };
  };
}
