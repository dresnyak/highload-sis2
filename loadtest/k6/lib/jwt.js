import { hmac } from 'k6/crypto';
import encoding from 'k6/encoding';
import { JWT_SECRET } from './config.js';

const header = encoding.b64encode(JSON.stringify({ alg: 'HS256', typ: 'JWT' }), 'rawurl');
const cache = new Map();
const CACHE_LIMIT = 20000;

export function token(userId) {
  let t = cache.get(userId);
  if (t) return t;
  const now = Math.floor(Date.now() / 1000);
  const payload = encoding.b64encode(JSON.stringify({ sub: String(userId), iat: now, exp: now + 6 * 3600 }), 'rawurl');
  const sig = hmac('sha256', JWT_SECRET, `${header}.${payload}`, 'base64rawurl');
  t = `${header}.${payload}.${sig}`;
  if (cache.size >= CACHE_LIMIT) cache.clear();
  cache.set(userId, t);
  return t;
}
