const pool = [];
const LIMIT = 1000;

export function remember(task) {
  pool.push(task);
  if (pool.length > LIMIT) pool.shift();
}

export function takeForPatch() {
  return pool.length ? pool[Math.floor(Math.random() * pool.length)] : null;
}

export function takeForDelete() {
  return pool.length ? pool.splice(Math.floor(Math.random() * pool.length), 1)[0] : null;
}
