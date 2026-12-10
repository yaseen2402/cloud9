const VALID_CATEGORIES = new Set(['cloud9', 'valorant', 'league']);
const DEFAULT_TAG = 'C9_W';

function keyFor(category) {
  return `lb:${category}`;
}

function sanitizeTag(raw) {
  const cleaned = String(raw ?? '')
    .toUpperCase()
    .replace(/[^A-Z0-9_]/g, '')
    .slice(0, 4);
  return cleaned || DEFAULT_TAG;
}

function clampInt(value, min, max) {
  const num = Number(value);
  if (!Number.isFinite(num)) return min;
  return Math.max(min, Math.min(max, Math.round(num)));
}

function parseZRevRangeWithScores(rawResult) {
  if (!Array.isArray(rawResult)) return [];
  const entries = [];
  for (let i = 0; i < rawResult.length; i += 2) {
    const member = String(rawResult[i] ?? '');
    const score = clampInt(rawResult[i + 1], 0, 250000);
    const [tagPart, gatesPart] = member.split('|');
    entries.push({
      tag: sanitizeTag(tagPart),
      score,
      gates: clampInt(gatesPart, 0, 20)
    });
  }
  return entries;
}

async function upstashPipeline(commands) {
  const url = process.env.UPSTASH_REDIS_REST_URL;
  const token = process.env.UPSTASH_REDIS_REST_TOKEN;
  if (!url || !token) {
    throw new Error('Missing UPSTASH_REDIS_REST_URL or UPSTASH_REDIS_REST_TOKEN');
  }

  const endpoint = `${url.replace(/\/+$/, '')}/pipeline`;
  const response = await fetch(endpoint, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json'
    },
    body: JSON.stringify(commands)
  });

  if (!response.ok) {
    const text = await response.text().catch(() => '');
    throw new Error(`Upstash REST error (${response.status}): ${text}`);
  }

  const data = await response.json();
  if (!Array.isArray(data)) {
    throw new Error('Unexpected Upstash pipeline response');
  }
  for (const item of data) {
    if (item && item.error) {
      throw new Error(`Upstash command error: ${item.error}`);
    }
  }
  return data.map(item => item?.result);
}

async function readJsonBody(req) {
  if (req.body && typeof req.body === 'object') {
    return req.body;
  }
  if (typeof req.body === 'string' && req.body.trim()) {
    return JSON.parse(req.body);
  }
  const chunks = [];
  for await (const chunk of req) {
    chunks.push(chunk);
  }
  const raw = Buffer.concat(chunks).toString('utf8').trim();
  return raw ? JSON.parse(raw) : {};
}

export default async function handler(req, res) {
  res.setHeader('Cache-Control', 'no-store');

  if (req.method === 'OPTIONS') {
    res.setHeader('Allow', 'GET, POST, DELETE, OPTIONS');
    return res.status(204).end();
  }

  try {
    if (req.method === 'GET') {
      const category = String(req.query?.category ?? '').toLowerCase();
      if (!VALID_CATEGORIES.has(category)) {
        return res.status(400).json({ error: 'Invalid category. Must be cloud9, valorant, or league.' });
      }

      const [rawEntries] = await upstashPipeline([
        ['ZREVRANGE', keyFor(category), 0, 4, 'WITHSCORES']
      ]);

      return res.status(200).json({
        entries: parseZRevRangeWithScores(rawEntries)
      });
    }

    if (req.method === 'POST') {
      let body;
      try {
        body = await readJsonBody(req);
      } catch {
        return res.status(400).json({ error: 'Invalid JSON body.' });
      }

      const category = String(body?.category ?? '').toLowerCase();
      if (!VALID_CATEGORIES.has(category)) {
        return res.status(400).json({ error: 'Invalid category. Must be cloud9, valorant, or league.' });
      }

      const tag = sanitizeTag(body?.tag);
      const score = clampInt(body?.score, 0, 250000);
      const gates = clampInt(body?.gates, 0, 20);
      const member = `${tag}|${gates}|${Date.now()}`;
      const key = keyFor(category);

      const [, , rawEntries] = await upstashPipeline([
        ['ZADD', key, score, member],
        ['ZREMRANGEBYRANK', key, 0, -51],
        ['ZREVRANGE', key, 0, 4, 'WITHSCORES']
      ]);

      return res.status(200).json({
        entries: parseZRevRangeWithScores(rawEntries)
      });
    }

    if (req.method === 'DELETE') {
      const requiredKey = process.env.STAFF_RESET_KEY;
      if (requiredKey) {
        const providedKey = req.headers['x-staff-key'];
        if (providedKey !== requiredKey) {
          return res.status(401).json({ error: 'Unauthorized' });
        }
      }

      const singleCategory = req.query?.category ? String(req.query.category).toLowerCase() : null;
      if (singleCategory) {
        if (!VALID_CATEGORIES.has(singleCategory)) {
          return res.status(400).json({ error: 'Invalid category. Must be cloud9, valorant, or league.' });
        }
        await upstashPipeline([['DEL', keyFor(singleCategory)]]);
      } else {
        await upstashPipeline([
          ['DEL', keyFor('cloud9'), keyFor('valorant'), keyFor('league')]
        ]);
      }

      return res.status(200).json({ ok: true });
    }

    res.setHeader('Allow', 'GET, POST, DELETE, OPTIONS');
    return res.status(405).json({ error: 'Method Not Allowed' });
  } catch (err) {
    console.error('Leaderboard API error:', err);
    return res.status(500).json({ error: 'Internal server error' });
  }
}
