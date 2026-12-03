import express from 'express';
import path from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const UPSTREAM = process.env.L2R_API_UPSTREAM || 'https://gbstudyselectionway.pages.dev';
const PORT = Number(process.env.PORT) || 3000;
const INDEX_FILE = path.join(__dirname, 'index.html');

const app = express();

const sendIndex = (_req, res) => {
  res.setHeader('cache-control', 'no-store');
  res.sendFile(INDEX_FILE);
};

app.get('/', sendIndex);
app.get('/index.html', sendIndex);

app.use(async (req, res) => {
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    return res.status(405).json({ error: 'Method not allowed' });
  }

  const ac = new AbortController();
  res.on('close', () => {
    if (!res.writableEnded) ac.abort();
  });

  try {
    const upstreamOrigin = new URL(UPSTREAM).origin;
    const safePath = '/' + req.originalUrl.replace(/^\/+/, '');
    const targetUrl = new URL(safePath, upstreamOrigin);
    if (targetUrl.origin !== upstreamOrigin) {
      return res.status(400).json({ error: 'Invalid path' });
    }

    const upstreamHeaders = {};
    for (const key of ['accept', 'range', 'if-range', 'if-modified-since', 'if-none-match']) {
      if (req.headers[key]) upstreamHeaders[key] = req.headers[key];
    }

    const upstreamRes = await fetch(targetUrl.toString(), {
      method: req.method,
      headers: upstreamHeaders,
      signal: ac.signal,
    });

    res.status(upstreamRes.status);
    for (const key of [
      'content-type',
      'content-length',
      'content-range',
      'accept-ranges',
      'content-disposition',
      'etag',
      'last-modified',
    ]) {
      const val = upstreamRes.headers.get(key);
      if (val) res.setHeader(key, val);
    }
    const isDynamic = req.path.startsWith('/api') || req.path.startsWith('/video');
    res.setHeader('cache-control', isDynamic ? 'no-store' : 'public, max-age=300');

    if (req.method === 'HEAD' || !upstreamRes.body) {
      return res.end();
    }

    await pipeline(Readable.fromWeb(upstreamRes.body), res);
  } catch (err) {
    if (err?.name === 'AbortError' || ac.signal.aborted || res.headersSent) {
      if (!res.writableEnded) res.end();
      return;
    }
    console.error('Upstream proxy error:', err);
    return res.status(502).json({ error: 'Upstream request failed' });
  }
});

const server = app.listen(PORT, () => {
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
