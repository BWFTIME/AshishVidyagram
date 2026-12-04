import express from 'express';
import crypto from 'node:crypto';
import path from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT) || 3000;
const INDEX_FILE = path.join(__dirname, 'index.html');

const VD_BATCHES_URL =
  process.env.VD_BATCHES_URL || 'https://lbhub8978.github.io/batches/vd.json';
const VD_FOLDER_API =
  process.env.VD_FOLDER_API || 'https://lbhubrwa.vercel.app/api/vd';
const LB_BACKENDS = (
  process.env.LB_BACKEND_URLS ||
  'https://lb-backend-ef81fa5a5e0c.herokuapp.com,https://lbhubackend.vercel.app'
)
  .split(',')
  .map((s) => s.trim().replace(/\/+$/, ''))
  .filter(Boolean);

const AES_KEY = Buffer.from('aXTdD4OfVKyepVZ4L7a1IzQ52YlCRBOz', 'utf8');
const AES_IV = Buffer.from('UQqz9fnyJ58Or8Qt', 'utf8');

function decryptPayload(payload) {
  if (!payload || payload.encrypted !== true || typeof payload.data !== 'string') {
    return payload;
  }
  const clean = payload.data.replace(/\s+/g, '');
  const decipher = crypto.createDecipheriv('aes-256-cbc', AES_KEY, AES_IV);
  const decrypted = Buffer.concat([
    decipher.update(Buffer.from(clean, 'base64')),
    decipher.final(),
  ]).toString('utf8');
  return JSON.parse(decrypted);
}

async function fetchJsonWithTimeout(url, options = {}, timeoutMs = 15000) {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), timeoutMs);
  try {
    const res = await fetch(url, { ...options, signal: ac.signal });
    const text = await res.text();
    let json = null;
    try {
      json = JSON.parse(text);
    } catch {
      json = null;
    }
    return { status: res.status, ok: res.ok, json, text };
  } finally {
    clearTimeout(timer);
  }
}

async function fetchBackend(apiPath, options = {}) {
  let lastErr = null;
  let lastResp = null;
  for (const base of LB_BACKENDS) {
    try {
      const resp = await fetchJsonWithTimeout(`${base}${apiPath}`, options, 15000);
      if (resp.status !== 511 && resp.status >= 500 && resp.status < 600) {
        lastResp = resp;
        continue;
      }
      return resp;
    } catch (err) {
      lastErr = err;
    }
  }
  if (lastResp) return lastResp;
  throw lastErr || new Error('Upstream backend unreachable');
}

const app = express();
app.use(express.json({ limit: '1mb' }));

// Simple in-memory cache for batch list
let batchCache = { ts: 0, items: null };

const sendIndex = (_req, res) => {
  res.setHeader('cache-control', 'no-store');
  res.sendFile(INDEX_FILE);
};

app.get('/', sendIndex);
app.get('/index.html', sendIndex);
app.get('/health', (_req, res) => res.status(200).json({ ok: true }));
app.get('/favicon.ico', (_req, res) =>
  res.redirect(302, 'https://i.ibb.co/GfN6H9cB/IMG-20261128-091909-354.jpg')
);

// 1. Vidyagram Batches List (from lbhubrwa.vercel.app/vd -> lbhub8978.github.io/batches/vd.json)
app.get(['/api/batches', '/api/vd/batches'], async (_req, res) => {
  try {
    const now = Date.now();
    if (batchCache.items && now - batchCache.ts < 60_000) {
      return res.json({ success: true, data: batchCache.items });
    }
    const resp = await fetchJsonWithTimeout(VD_BATCHES_URL, {
      headers: { Accept: 'application/json' },
    });
    if (!resp.ok || !Array.isArray(resp.json)) {
      return res
        .status(resp.status || 502)
        .json({ success: false, error: 'Failed to load Vidyagram batches' });
    }
    const seen = new Set();
    const items = [];
    for (const row of resp.json) {
      if (!row || typeof row !== 'object') continue;
      const rawId = row.batch_id ?? row.course_id ?? row.courseid ?? row.id;
      if (rawId == null) continue;
      const id = String(rawId).trim();
      if (!id || seen.has(id)) continue;
      seen.add(id);
      const title =
        [row.batch_name, row.course_name, row.title, row.name].find(
          (v) => typeof v === 'string' && v.trim() && v.trim().toLowerCase() !== 'null'
        ) || 'Untitled Batch';
      const banner =
        [row.thumbnail, row.banner, row.course_thumbnail, row.preview_image, row.banner_image].find(
          (v) => typeof v === 'string' && /^https?:\/\//i.test(v.trim())
        ) || '';
      items.push({ id, title: title.trim(), banner: banner.trim() });
    }
    batchCache = { ts: now, items };
    res.setHeader('cache-control', 'no-store');
    return res.json({ success: true, data: items });
  } catch (err) {
    console.error('Batches error:', err);
    return res.status(502).json({ success: false, error: 'Batches upstream failed' });
  }
});

// 2. Vidyagram Folder / Subjects / Classes / PDFs (from https://lbhubrwa.vercel.app/api/vd)
app.get('/api/vd', async (req, res) => {
  try {
    const courseId = String(req.query.course_id || '').trim();
    if (!courseId) {
      return res.status(400).json({ state: 400, msg: 'Missing course_id' });
    }
    const params = new URLSearchParams({ course_id: courseId });
    if (req.query.path) {
      params.set('path', String(req.query.path));
    }
    const resp = await fetchJsonWithTimeout(
      `${VD_FOLDER_API}?${params.toString()}`,
      {
        headers: {
          Accept: 'application/json',
          'User-Agent': 'Mozilla/5.0',
          Referer: 'https://lbhubrwa.vercel.app/vd',
        },
      },
      20000
    );
    res.setHeader('cache-control', 'no-store');
    if (!resp.json) {
      return res.status(resp.status || 502).json({ error: 'Invalid folder response' });
    }
    return res.status(resp.status).json(resp.json);
  } catch (err) {
    console.error('Folder API error:', err);
    return res.status(502).json({ error: 'Failed to load folder content' });
  }
});

// 3. Key Status / Generate / Verify (proxies lb-backend key endpoints + decrypts genkeyaes)
app.get('/api/vd/key/status', async (req, res) => {
  try {
    const deviceId = String(req.query.device_id || req.headers['x-device-id'] || '').trim();
    if (!deviceId) return res.status(400).json({ verified: false, error: 'Missing device_id' });
    const resp = await fetchBackend(`/api/key/status?device_id=${encodeURIComponent(deviceId)}`, {
      headers: { Accept: 'application/json' },
    });
    const data = resp.json ? decryptPayload(resp.json) : { verified: false };
    res.setHeader('cache-control', 'no-store');
    return res.status(resp.status).json(data);
  } catch (err) {
    console.error('Key status error:', err);
    return res.status(502).json({ verified: false, error: 'Key status check failed' });
  }
});

app.get('/api/vd/key/generate', async (req, res) => {
  try {
    const deviceId = String(req.query.device_id || req.headers['x-device-id'] || '').trim();
    if (!deviceId) return res.status(400).json({ error: 'Missing device_id' });
    const resp = await fetchBackend('/api/genkeyaes', {
      headers: { Accept: 'application/json', 'x-device-id': deviceId },
    });
    if (!resp.ok || !resp.json) {
      return res.status(resp.status || 502).json(resp.json || { error: 'Failed to generate key' });
    }
    const data = decryptPayload(resp.json);
    res.setHeader('cache-control', 'no-store');
    return res.json(data);
  } catch (err) {
    console.error('Key generate error:', err);
    return res.status(502).json({ error: 'Could not generate verification link' });
  }
});

app.post('/api/vd/key/verify', async (req, res) => {
  try {
    const deviceId = String(req.body?.device_id || req.headers['x-device-id'] || '').trim();
    const apiKey = String(req.body?.api_key || '').trim();
    if (!deviceId || !apiKey) {
      return res.status(400).json({ error: 'device_id and api_key are required' });
    }
    const resp = await fetchBackend('/api/key/verify', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({ device_id: deviceId, api_key: apiKey }),
    });
    const data = resp.json ? decryptPayload(resp.json) : { error: 'Invalid response' };
    res.setHeader('cache-control', 'no-store');
    return res.status(resp.status).json(data);
  } catch (err) {
    console.error('Key verify error:', err);
    return res.status(502).json({ error: 'Verification request failed' });
  }
});

// 4. Class Video Details & PDF Details
app.get('/api/vd/:courseId/classes/:classId', async (req, res) => {
  try {
    const { courseId, classId } = req.params;
    const deviceId = String(req.headers['x-device-id'] || req.query.device_id || '').trim();
    const resp = await fetchBackend(
      `/api/vd/${encodeURIComponent(courseId)}/classes/${encodeURIComponent(classId)}`,
      {
        headers: {
          Accept: 'application/json',
          ...(deviceId ? { 'x-device-id': deviceId } : {}),
        },
      }
    );
    res.setHeader('cache-control', 'no-store');
    if (resp.status === 511) {
      return res.status(511).json({ error: 'unauthorized access', needsKey: true });
    }
    if (!resp.json) {
      return res.status(resp.status || 502).json({ error: 'Invalid class response' });
    }
    const data = decryptPayload(resp.json);
    return res.status(resp.status).json(data);
  } catch (err) {
    console.error('Class details error:', err);
    return res.status(502).json({ error: 'Failed to load class details' });
  }
});

app.get('/api/vd/:courseId/pdfs/:pdfId', async (req, res) => {
  try {
    const { courseId, pdfId } = req.params;
    const deviceId = String(req.headers['x-device-id'] || req.query.device_id || '').trim();
    const resp = await fetchBackend(
      `/api/vd/${encodeURIComponent(courseId)}/pdfs/${encodeURIComponent(pdfId)}`,
      {
        headers: {
          Accept: 'application/json',
          ...(deviceId ? { 'x-device-id': deviceId } : {}),
        },
      }
    );
    res.setHeader('cache-control', 'no-store');
    if (resp.status === 511) {
      return res.status(511).json({ error: 'unauthorized access', needsKey: true });
    }
    if (!resp.json) {
      return res.status(resp.status || 502).json({ error: 'Invalid PDF response' });
    }
    const data = decryptPayload(resp.json);
    return res.status(resp.status).json(data);
  } catch (err) {
    console.error('PDF details error:', err);
    return res.status(502).json({ error: 'Failed to load PDF details' });
  }
});

function unwrapWorkerUrl(rawUrl) {
  if (typeof rawUrl !== 'string' || !rawUrl) return '';
  const trimmed = rawUrl.trim();
  try {
    const u = new URL(trimmed);
    if (u.hostname.endsWith('workers.dev')) {
      const inner = u.searchParams.get('url');
      if (inner && /^https?:\/\//i.test(inner)) return inner;
    }
  } catch {}
  return trimmed;
}

function isLikelyM3u8Url(u) {
  return /\.m3u8(\?|#|$)/i.test(u);
}

function isBinarySegmentUrl(u) {
  return /\.(ts|m4s|mp4|m4v|webm|mov|mkv|aac|mp3|pdf|png|jpg|jpeg|webp|gif|key)(\?|#|$)/i.test(u);
}

// 5. Media & PDF Proxy (handles Referer/no-Referer CDNs, redirects, & m3u8 rewriting)
app.get('/api/vd/proxy', async (req, res) => {
  const rawTarget = String(req.query.url || '').trim();
  const target = unwrapWorkerUrl(rawTarget);
  if (!/^https?:\/\//i.test(target)) {
    return res.status(400).json({ error: 'Invalid url' });
  }

  const ac = new AbortController();
  res.on('close', () => {
    if (!res.writableEnded) ac.abort();
  });

  try {
    const explicitRef = String(req.query.ref || '').trim();
    const baseHeaders = {
      'User-Agent':
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
      Accept: '*/*',
    };
    if (!isLikelyM3u8Url(target)) {
      if (req.headers.range) baseHeaders.Range = req.headers.range;
      if (req.headers['if-range']) baseHeaders['If-Range'] = req.headers['if-range'];
    }

    const doFetch = async (refVal) => {
      const h = { ...baseHeaders };
      if (refVal) {
        h.Referer = refVal;
        try {
          h.Origin = new URL(refVal).origin;
        } catch {}
      }
      return fetch(target, { headers: h, redirect: 'follow', signal: ac.signal });
    };

    let usedRef = explicitRef;
    let upstreamRes = await doFetch(usedRef);

    if (upstreamRes.status === 401 || upstreamRes.status === 403) {
      const fallbacks = explicitRef
        ? [
            '',
            'https://appx-play.akamai.net.in/',
            'https://lbhubrwa.vercel.app/',
            'https://hranker.com/',
            'https://vidyagram.com/',
          ]
        : [
            'https://appx-play.akamai.net.in/',
            'https://lbhubrwa.vercel.app/',
            'https://hranker.com/',
            'https://vidyagram.com/',
          ];

      for (const candRef of fallbacks) {
        if (candRef === usedRef) continue;
        try {
          upstreamRes.body?.cancel?.().catch(() => {});
        } catch {}
        const attempt = await doFetch(candRef);
        upstreamRes = attempt;
        usedRef = candRef;
        if (attempt.ok) break;
      }
    }

    const finalUrl = upstreamRes.url || target;
    const ct = upstreamRes.headers.get('content-type') || '';
    const m3u8ByHeaderOrUrl =
      /mpegurl/i.test(ct) || isLikelyM3u8Url(finalUrl) || isLikelyM3u8Url(target);
    const maybeTextPlaylist =
      !m3u8ByHeaderOrUrl &&
      !isBinarySegmentUrl(finalUrl) &&
      /text\/plain/i.test(ct);

    if (upstreamRes.ok && (m3u8ByHeaderOrUrl || maybeTextPlaylist)) {
      const playlist = await upstreamRes.text();
      const trimmedBody = playlist.trimStart();
      if (m3u8ByHeaderOrUrl || trimmedBody.startsWith('#EXTM3U')) {
        const baseUrl = new URL(finalUrl);
        const signedKeys = [
          'token',
          'token_path',
          'expires',
          'Policy',
          'Signature',
          'Key-Pair-Id',
          'hdnts',
          'st',
          'e',
          'md5',
          'wmsAuthSign',
        ];
        const inheritedParams = new URLSearchParams();
        for (const [k, v] of baseUrl.searchParams.entries()) {
          if (baseUrl.searchParams.has('token') || signedKeys.includes(k)) {
            inheritedParams.set(k, v);
          }
        }

        const makeProxyUrl = (raw) => {
          const resolved = new URL(raw, baseUrl);
          if (resolved.hostname === baseUrl.hostname) {
            inheritedParams.forEach((v, k) => {
              if (!resolved.searchParams.has(k)) resolved.searchParams.set(k, v);
            });
          }
          const q = new URLSearchParams({ url: resolved.toString() });
          if (usedRef) q.set('ref', usedRef);
          return `/api/vd/proxy?${q.toString()}`;
        };

        const rewritten = playlist
          .split(/\r?\n/)
          .map((line) => {
            const trimmed = line.trim();
            if (!trimmed) return line;
            if (trimmed.startsWith('#')) {
              return line.replace(/URI=(?:"([^"]+)"|'([^']+)')/gi, (_m, u1, u2) => {
                const uri = u1 ?? u2;
                try {
                  return `URI="${makeProxyUrl(uri)}"`;
                } catch {
                  return `URI="${uri}"`;
                }
              });
            }
            try {
              return makeProxyUrl(trimmed);
            } catch {
              return line;
            }
          })
          .join('\n');

        res.status(upstreamRes.status);
        res.setHeader('access-control-allow-origin', '*');
        res.setHeader('content-type', 'application/vnd.apple.mpegurl; charset=utf-8');
        res.setHeader('cache-control', 'no-store');
        return res.send(rewritten);
      }

      res.status(upstreamRes.status);
      res.setHeader('access-control-allow-origin', '*');
      if (ct) res.setHeader('content-type', ct);
      res.setHeader('cache-control', 'no-store');
      return res.send(playlist);
    }

    res.status(upstreamRes.status);
    res.setHeader('access-control-allow-origin', '*');
    for (const k of [
      'content-type',
      'content-length',
      'content-range',
      'accept-ranges',
      'etag',
      'last-modified',
    ]) {
      const v = upstreamRes.headers.get(k);
      if (v) res.setHeader(k, v);
    }
    if (req.query.dl === '1') {
      const fname = String(req.query.name || 'file').replace(/[^a-zA-Z0-9._-]/g, '_');
      res.setHeader('content-disposition', `attachment; filename="${fname}"`);
    } else {
      const cd = upstreamRes.headers.get('content-disposition');
      if (cd) res.setHeader('content-disposition', cd);
    }
    res.setHeader('cache-control', 'no-store');

    if (!upstreamRes.body) return res.end();
    await pipeline(Readable.fromWeb(upstreamRes.body), res);
  } catch (err) {
    if (err?.name === 'AbortError' || ac.signal.aborted || res.headersSent) {
      if (!res.writableEnded) res.end();
      return;
    }
    console.error('Proxy error:', err);
    return res.status(502).json({ error: 'Stream proxy failed' });
  }
});

// Fallback for SPA hash routes
app.use((_req, res) => {
  res.status(404).json({ error: 'Not found' });
});

const server = app.listen(PORT, '0.0.0.0', () => {
  console.log(`Server listening on http://0.0.0.0:${PORT}`);
});

const shutdown = () => {
  server.close(() => process.exit(0));
  if (typeof server.closeAllConnections === 'function') {
    server.closeAllConnections();
  }
};

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
