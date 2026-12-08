// Vercel Serverless Function — penyimpanan data Absensi Santri (tanpa akun).
// Data disimpan di Upstash Redis (Vercel Marketplace → Storage) dengan kunci = hash dari "kode sinkron".
// Env yang dipakai (otomatis dibuat saat Redis dihubungkan ke project):
//   KV_REST_API_URL + KV_REST_API_TOKEN   (atau UPSTASH_REDIS_REST_URL + UPSTASH_REDIS_REST_TOKEN)
const crypto = require('crypto');
const zlib = require('zlib');

const REDIS_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const REDIS_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const MAX_STORED_CHARS = 950000; // batas aman request Upstash (~1 MB)

async function redis(command) {
  const r = await fetch(REDIS_URL, {
    method: 'POST',
    headers: { Authorization: `Bearer ${REDIS_TOKEN}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(command),
  });
  const j = await r.json().catch(() => ({}));
  if (!r.ok || j.error) throw new Error(j.error || `Redis HTTP ${r.status}`);
  return j.result;
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');

  if (!REDIS_URL || !REDIS_TOKEN) {
    return res.status(500).json({ error: 'Database belum terhubung. Hubungkan Upstash Redis ke project Vercel lalu redeploy.' });
  }

  const code = String(req.headers['x-sync-code'] || '').trim().toLowerCase();
  if (code.length < 8 || code.length > 64) {
    return res.status(400).json({ error: 'Kode sinkron tidak valid (minimal 8 karakter).' });
  }
  const key = 'absensi:v1:' + crypto.createHash('sha256').update(code).digest('hex');

  try {
    if (req.method === 'GET') {
      const raw = await redis(['GET', key]);
      if (!raw) return res.status(200).json({ rev: 0 });
      const rec = JSON.parse(raw);
      if (req.query && req.query.meta) return res.status(200).json({ rev: rec.rev, updatedAt: rec.updatedAt });
      const data = JSON.parse(zlib.gunzipSync(Buffer.from(rec.gz, 'base64')).toString('utf8'));
      return res.status(200).json({ rev: rec.rev, updatedAt: rec.updatedAt, data });
    }

    if (req.method === 'PUT') {
      const body = typeof req.body === 'string' ? JSON.parse(req.body) : (req.body || {});
      const data = body.data;
      if (!data || !Array.isArray(data.santri) || !data.hijriRecords || typeof data.hijriRecords !== 'object') {
        return res.status(400).json({ error: 'Format data tidak valid.' });
      }
      const raw = await redis(['GET', key]);
      const current = raw ? JSON.parse(raw) : { rev: 0 };
      if (!body.force && Number(body.baseRev || 0) !== current.rev) {
        return res.status(409).json({ error: 'conflict', rev: current.rev });
      }
      const gz = zlib.gzipSync(Buffer.from(JSON.stringify(data), 'utf8')).toString('base64');
      if (gz.length > MAX_STORED_CHARS) {
        return res.status(413).json({ error: 'Data terlalu besar untuk disinkronkan (batas ±1 MB setelah dikompres).' });
      }
      const rec = { rev: current.rev + 1, updatedAt: Date.now(), gz };
      await redis(['SET', key, JSON.stringify(rec)]);
      return res.status(200).json({ rev: rec.rev, updatedAt: rec.updatedAt });
    }

    res.setHeader('Allow', 'GET, PUT');
    return res.status(405).json({ error: 'Method tidak didukung.' });
  } catch (err) {
    console.error('api/state error:', err);
    return res.status(500).json({ error: 'Terjadi kesalahan di server.' });
  }
};
