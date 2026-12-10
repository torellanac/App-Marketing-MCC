// Servidor de datos: guarda todo en Upstash Redis (conectado desde el Marketplace de Vercel).
const crypto = require('crypto');

const REDIS_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const REDIS_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const COLS = ['items', 'events', 'brand', 'cars', 'reservas'];

async function redis(cmds) {
  const r = await fetch(REDIS_URL + '/pipeline', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + REDIS_TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmds),
  });
  if (!r.ok) throw new Error('redis ' + r.status);
  const j = await r.json();
  return j.map((x) => {
    if (x.error) throw new Error(x.error);
    return x.result;
  });
}

function same(a, b) {
  const x = Buffer.from(String(a));
  const y = Buffer.from(String(b));
  return x.length === y.length && crypto.timingSafeEqual(x, y);
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const pw = process.env.APP_PASSWORD;
  if (!pw || !REDIS_URL || !REDIS_TOKEN) return res.status(500).json({ error: 'not_configured' });
  if (!same(req.headers['x-key'] || '', pw)) {
    await new Promise((r) => setTimeout(r, 500));
    return res.status(401).json({ error: 'auth' });
  }
  try {
    if (req.method === 'GET') {
      if (req.query && req.query.ping) return res.status(200).json({ ok: true });
      const [cur] = await redis([['GET', 'inv:v']]);
      const v = parseInt(cur || '0', 10);
      if (req.query && String(v) === String(req.query.v)) return res.status(200).json({ same: true, v });
      const out = await redis(COLS.map((c) => ['HGETALL', 'inv:' + c]));
      const state = {};
      COLS.forEach((c, i) => {
        const o = {};
        const a = out[i] || [];
        const pairs = Array.isArray(a) ? Array.from({ length: a.length / 2 }, (_, k) => [a[2 * k], a[2 * k + 1]]) : Object.entries(a);
        for (const [k, val] of pairs) {
          try { o[k] = JSON.parse(val); } catch (e) { /* ignora entradas dañadas */ }
        }
        state[c] = o;
      });
      return res.status(200).json({ v, state });
    }
    if (req.method === 'POST') {
      const { op, col, id, data } = req.body || {};
      if (!COLS.includes(col) || typeof id !== 'string' || !/^[\w-]{1,100}$/.test(id)) {
        return res.status(400).json({ error: 'bad_request' });
      }
      const key = 'inv:' + col;
      if (op === 'delete') {
        await redis([['HDEL', key, id]]);
      } else if (op === 'set' || op === 'update') {
        if (!data || typeof data !== 'object' || Array.isArray(data)) return res.status(400).json({ error: 'bad_request' });
        let doc = data;
        if (op === 'update') {
          const [cur] = await redis([['HGET', key, id]]);
          if (!cur) return res.status(404).json({ error: 'not_found' });
          doc = { ...JSON.parse(cur), ...data };
        }
        const s = JSON.stringify(doc);
        if (s.length > 400000) return res.status(413).json({ error: 'too_large' });
        await redis([['HSET', key, id, s]]);
      } else {
        return res.status(400).json({ error: 'bad_request' });
      }
      const [nv] = await redis([['INCR', 'inv:v']]);
      return res.status(200).json({ ok: true, v: nv });
    }
    return res.status(405).json({ error: 'method' });
  } catch (e) {
    return res.status(500).json({ error: 'server' });
  }
};
