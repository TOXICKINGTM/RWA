import express from 'express';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT) || 3000;
const INDEX_FILE = path.join(__dirname, 'index.html');
const DATA_DIR = path.join(__dirname, 'data');
const LOCAL_BATCHES_FILE = path.join(DATA_DIR, 'batches.json');
const LOCAL_LIBRARY_FILE = path.join(DATA_DIR, 'library.json');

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

/* ---------- Permanent Local JSON Store ---------- */
function ensureDataDir() {
  fs.mkdirSync(DATA_DIR, { recursive: true });
}

function writeJsonAtomicSync(filePath, data) {
  ensureDataDir();
  const tmpPath = `${filePath}.${process.pid}.${Date.now()}.tmp`;
  fs.writeFileSync(tmpPath, JSON.stringify(data, null, 2), 'utf8');
  fs.renameSync(tmpPath, filePath);
}

let libraryState = { mtimeMs: -1, data: null };
function readLibrary() {
  const empty = {
    courses: {},
    folders: {},
    classes: {},
    pdfs: {},
    keys: { activeDeviceId: '', verifiedKeys: {}, verifiedDevices: {} },
  };
  try {
    const stat = fs.statSync(LOCAL_LIBRARY_FILE);
    if (libraryState.data && stat.mtimeMs === libraryState.mtimeMs) {
      return libraryState.data;
    }
    const parsed = JSON.parse(fs.readFileSync(LOCAL_LIBRARY_FILE, 'utf8'));
    const rawKeys = parsed?.keys && typeof parsed.keys === 'object' ? parsed.keys : {};
    const normalized = {
      courses: parsed?.courses && typeof parsed.courses === 'object' ? parsed.courses : {},
      folders: parsed?.folders && typeof parsed.folders === 'object' ? parsed.folders : {},
      classes: parsed?.classes && typeof parsed.classes === 'object' ? parsed.classes : {},
      pdfs: parsed?.pdfs && typeof parsed.pdfs === 'object' ? parsed.pdfs : {},
      keys: {
        activeDeviceId: typeof rawKeys.activeDeviceId === 'string' ? rawKeys.activeDeviceId : '',
        verifiedKeys:
          rawKeys.verifiedKeys && typeof rawKeys.verifiedKeys === 'object' ? rawKeys.verifiedKeys : {},
        verifiedDevices:
          rawKeys.verifiedDevices && typeof rawKeys.verifiedDevices === 'object'
            ? rawKeys.verifiedDevices
            : {},
      },
    };
    libraryState = { mtimeMs: stat.mtimeMs, data: normalized };
    return normalized;
  } catch {
    if (!libraryState.data) {
      libraryState = { mtimeMs: -1, data: empty };
    }
    return libraryState.data;
  }
}

let saveQueue = Promise.resolve();
function mutateLibrary(mutator) {
  saveQueue = saveQueue
    .then(() => {
      const lib = readLibrary();
      mutator(lib);
      writeJsonAtomicSync(LOCAL_LIBRARY_FILE, lib);
      const stat = fs.statSync(LOCAL_LIBRARY_FILE);
      libraryState = { mtimeMs: stat.mtimeMs, data: lib };
    })
    .catch((err) => {
      console.error('Library JSON save error:', err);
    });
  return saveQueue;
}

let batchesFileState = { mtimeMs: -1, data: null };
function readBatchesFile() {
  try {
    const stat = fs.statSync(LOCAL_BATCHES_FILE);
    if (batchesFileState.data && stat.mtimeMs === batchesFileState.mtimeMs) {
      return batchesFileState.data;
    }
    const parsed = JSON.parse(fs.readFileSync(LOCAL_BATCHES_FILE, 'utf8'));
    if (Array.isArray(parsed)) {
      batchesFileState = { mtimeMs: stat.mtimeMs, data: parsed };
      return parsed;
    }
    return null;
  } catch {
    return null;
  }
}

function saveBatchesFile(rawArr) {
  if (!Array.isArray(rawArr) || !rawArr.length) return;
  try {
    writeJsonAtomicSync(LOCAL_BATCHES_FILE, rawArr);
    const stat = fs.statSync(LOCAL_BATCHES_FILE);
    batchesFileState = { mtimeMs: stat.mtimeMs, data: rawArr };
  } catch (err) {
    console.error('Batches JSON save error:', err);
  }
}

function normalizeBatchRows(rawRows) {
  const seen = new Set();
  const items = [];
  for (const row of rawRows) {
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
  return items;
}

function extractClassMediaItem(raw) {
  const payload = raw && raw.data !== undefined ? raw.data : raw;
  const item = Array.isArray(payload) ? payload[0] : payload;
  if (!item || typeof item !== 'object') return null;
  return item;
}

function hasPlayableMedia(item) {
  if (!item || typeof item !== 'object') return false;
  const strFields = [
    item.download_link,
    item.url,
    item.video_url,
    item.videoUrl,
    item.hls_url,
    item.hlsUrl,
    item.stream_url,
    item.streamUrl,
    item.playbackUrl,
    item.class_link,
    item.link,
    item.video_id,
    item.youtube_id,
    item.yt_id,
    item.pdf_link,
    item.pdfUrl,
    item.pdf_url,
  ];
  if (strFields.some((v) => typeof v === 'string' && v.trim().length > 0)) return true;
  if (Array.isArray(item.qualities) && item.qualities.some((q) => q && q.url)) return true;
  if (Array.isArray(item.mp4Recordings) && item.mp4Recordings.length > 0) return true;
  if (item.download_links && typeof item.download_links === 'object' && Object.keys(item.download_links).length > 0) return true;
  if (Array.isArray(item.class_pdfs) && item.class_pdfs.some((p) => p && p.url)) return true;
  return false;
}

function extractPdfUrl(item) {
  if (!item || typeof item !== 'object') return '';
  return (
    item.pdf_link ||
    item.pdfUrl ||
    item.pdf_url ||
    item.file_url ||
    item.fileUrl ||
    item.signedUrl ||
    item.downloadUrl ||
    item.download_url ||
    item.download_link ||
    item.url ||
    ''
  );
}

const STRIP_DEVICE_KEYS = new Set([
  'device_id',
  'deviceid',
  'x_device_id',
  'xdeviceid',
  'user_id',
  'userid',
  'session_id',
  'sessionid',
  'api_key',
  'apikey',
  'ip',
  'client_ip',
  'clientip',
  'verified_by',
  'verifiedat',
  'verified_until',
]);

function sanitizeSharedRecord(val) {
  if (Array.isArray(val)) return val.map(sanitizeSharedRecord);
  if (!val || typeof val !== 'object') return val;
  const out = {};
  for (const [k, v] of Object.entries(val)) {
    if (STRIP_DEVICE_KEYS.has(k.toLowerCase())) continue;
    out[k] = sanitizeSharedRecord(v);
  }
  return out;
}

function saveVerifiedSession(lib, { apiKey = '', deviceId = '' }) {
  if (!lib.keys || typeof lib.keys !== 'object') {
    lib.keys = { activeDeviceId: '', verifiedKeys: {}, verifiedDevices: {} };
  }
  const now = new Date().toISOString();
  if (deviceId) {
    const prev = lib.keys.verifiedDevices[deviceId] || {};
    lib.keys.verifiedDevices[deviceId] = {
      deviceId,
      apiKey: apiKey || prev.apiKey || '',
      verified: true,
      verifiedAt: prev.verifiedAt || now,
      lastUsedAt: now,
    };
    lib.keys.activeDeviceId = deviceId;
  }
  if (apiKey) {
    const prevKey = lib.keys.verifiedKeys[apiKey] || {};
    lib.keys.verifiedKeys[apiKey] = {
      apiKey,
      deviceId: deviceId || prevKey.deviceId || lib.keys.activeDeviceId || '',
      verified: true,
      verifiedAt: prevKey.verifiedAt || now,
      lastUsedAt: now,
    };
  }
}

function invalidateVerifiedDevice(lib, badDeviceId) {
  if (!lib.keys || !badDeviceId) return;
  if (lib.keys.verifiedDevices) delete lib.keys.verifiedDevices[badDeviceId];
  if (lib.keys.verifiedKeys) {
    for (const [k, entry] of Object.entries(lib.keys.verifiedKeys)) {
      if (entry && entry.deviceId === badDeviceId) delete lib.keys.verifiedKeys[k];
    }
  }
  if (lib.keys.activeDeviceId === badDeviceId) {
    const remaining = Object.keys(lib.keys.verifiedDevices || {});
    lib.keys.activeDeviceId = remaining.length ? remaining[remaining.length - 1] : '';
  }
}

async function fetchBackendWithVerifiedSession(apiPath, clientDeviceId, library) {
  const candidates = [];
  if (clientDeviceId) candidates.push(clientDeviceId);
  const savedActive = library?.keys?.activeDeviceId || '';
  if (savedActive && savedActive !== clientDeviceId) candidates.push(savedActive);
  if (!candidates.length) candidates.push('');

  let lastResp = null;
  for (const candId of candidates) {
    const resp = await fetchBackend(apiPath, {
      headers: {
        Accept: 'application/json',
        ...(candId ? { 'x-device-id': candId } : {}),
      },
    });
    lastResp = resp;
    if (resp.status === 511) {
      if (candId && library?.keys?.verifiedDevices?.[candId]) {
        await mutateLibrary((lib) => invalidateVerifiedDevice(lib, candId));
      }
      continue;
    }
    if (resp.ok && candId && !library?.keys?.verifiedDevices?.[candId]) {
      await mutateLibrary((lib) => saveVerifiedSession(lib, { deviceId: candId }));
    }
    return resp;
  }
  return lastResp;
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

// Browser Access Key Verification (per-browser lock for batches)
const VALID_ACCESS_KEYS = new Set([
  'L2R STUDY - K9Q2-P4M8-V3L6', 'L2R STUDY - Z2W1-N9X4-C7B5', 'L2R STUDY - M6V8-L1K3-Q5P7', 'L2R STUDY - P8C2-X4N9-Z5H7',
  'L2R STUDY - V9L3-Q2M1-P6W8', 'L2R STUDY - C4Z5-B3H9-X2K6', 'L2R STUDY - M5Q7-W8V1-L4N9', 'L2R STUDY - K1H3-P6C5-Z8V2',
  'L2R STUDY - W8L9-N3X4-Q7K1', 'L2R STUDY - C2P1-V5H9-Z6B3', 'L2R STUDY - X6N4-Q8W3-P1L7', 'L2R STUDY - Z5V8-L2K6-C9M1',
  'L2R STUDY - W1C3-N4X8-V2Q9', 'L2R STUDY - K7M5-P9L1-H4W6', 'L2R STUDY - V4X2-Q6N8-Z3P5', 'L2R STUDY - P9W1-K5H7-M2V8',
  'L2R STUDY - Z8C3-X1V9-Q6K2', 'L2R STUDY - M2L6-P4H3-N7X5', 'L2R STUDY - Q5V7-Z8W4-C1P9', 'L2R STUDY - X3N8-K1M2-V5L6',
  'L2R STUDY - P6L1-V9N3-Q5K7', 'L2R STUDY - W7H8-M2Z4-P1X9', 'L2R STUDY - K4Q5-L8N1-C3W7', 'L2R STUDY - Z9M6-X5V2-H8K4',
  'L2R STUDY - Q1W3-P7C9-V2L8', 'L2R STUDY - H5X8-N3M6-Z1P4', 'L2R STUDY - V8K7-Q4W1-C6N5', 'L2R STUDY - P2C3-X9V5-M8H1',
  'L2R STUDY - Z6N1-K7L9-Q3P2', 'L2R STUDY - W1X4-H2C6-V7K3', 'L2R STUDY - Q9M3-P5N8-Z4L6', 'L2R STUDY - K2V7-W3X1-C9P8',
  'L2R STUDY - L6C1-N8Z5-V2W4', 'L2R STUDY - M3K8-Q1P7-X6H2', 'L2R STUDY - V5N9-L4W2-K7Q8', 'L2R STUDY - P1H4-Z9M6-V3L1',
  'L2R STUDY - K8Q6-N2X3-C4P9', 'L2R STUDY - V3L5-H7W1-Z8K2', 'L2R STUDY - X4C2-Q9P5-V1N7', 'L2R STUDY - Z7M9-L1W8-H5X3',
  'L2R STUDY - K5V3-N1X7-Q4W6', 'L2R STUDY - W8C9-M6Z2-P1L5', 'L2R STUDY - X2N5-K4Q8-C3V9', 'L2R STUDY - P3M1-V7L2-Z8H6',
  'L2R STUDY - Q6W4-H1K9-P5C7', 'L2R STUDY - Z5V8-L3X2-M4N1', 'L2R STUDY - K9P3-N8Q7-V2Z5', 'L2R STUDY - C1V6-X5H4-P9L8',
  'L2R STUDY - V7L9-Q2W1-Z6N3', 'L2R STUDY - P4H8-M3C7-K1V2', 'L2R STUDY - N6Z1-W5X9-Q8P4', 'L2R STUDY - K2C5-V1M6-L9W3',
  'L2R STUDY - Z8V7-X4N2-Q3K5', 'L2R STUDY - Q1W9-P6H3-C7V4', 'L2R STUDY - L5K4-N7Z8-X2P6', 'L2R STUDY - C3M2-V9Q1-H5W7',
  'L2R STUDY - P7W8-K2L6-Z4X9', 'L2R STUDY - V4H1-Q3C5-N8M2', 'L2R STUDY - Z6X3-P1V7-K9L4', 'L2R STUDY - M9N2-W4K8-Q5P1',
  'L2R STUDY - K7P8-V2L3-Q9N6', 'L2R STUDY - W3C2-M5Z1-P6X4', 'L2R STUDY - N6Q5-K1X7-L4V9', 'L2R STUDY - Z1M8-X9C2-H5W6',
  'L2R STUDY - V8L4-Q3P7-N1K5', 'L2R STUDY - K2H6-W7X1-Z8V3', 'L2R STUDY - P5N3-L2V9-Q4K1', 'L2R STUDY - C4M1-V6H8-P7Z2',
  'L2R STUDY - Q9W2-X1N5-L3C6', 'L2R STUDY - Z3V7-P8K4-M2W9', 'L2R STUDY - K6C9-V5X3-Q1P4', 'L2R STUDY - L1M8-N4Z2-W7V6',
  'L2R STUDY - X2W5-Q7K6-C1N9', 'L2R STUDY - P9H4-Z3M5-V8L2', 'L2R STUDY - V1K7-L6W3-X4P8', 'L2R STUDY - C5N2-Q8P1-H9Z3',
  'L2R STUDY - W4X6-K3V9-M1C7', 'L2R STUDY - Z7M2-N1L8-Q5V4', 'L2R STUDY - V3Q6-X2C4-P8N7', 'L2R STUDY - H8K1-L5Z9-V6X3',
  'L2R STUDY - J4R2-M9K3-T1W5', 'L2R STUDY - B8Y1-N6P4-X2V7', 'L2R STUDY - D3F9-L5H8-K1Q6', 'L2R STUDY - G7C2-W4X3-P9M2',
  'L2R STUDY - H1V6-K8L7-N3Z5', 'L2R STUDY - M5K9-P2Q4-V1W8', 'L2R STUDY - Q3N1-X6C8-L4P7', 'L2R STUDY - T9W2-H1M5-V6K3',
  'L2R STUDY - X4B7-K9N1-P2L8', 'L2R STUDY - C1Z8-V3Q5-M4H6', 'L2R STUDY - N8P3-L1W9-K7X2', 'L2R STUDY - K2V4-M6C1-P8Q9',
  'L2R STUDY - P5H7-X2N3-V1L4', 'L2R STUDY - W9K1-Q4Z6-M2C8', 'L2R STUDY - L3M5-V8P1-K9X7', 'L2R STUDY - V7N2-H3W4-C1K6',
  'L2R STUDY - Z4X8-P1L9-Q5M2', 'L2R STUDY - K6C3-W2V1-N8P4', 'L2R STUDY - M1Q9-K7H5-X3L2', 'L2R STUDY - P8V4-N2Z1-W6K9',
]);

function normalizeAccessKey(raw) {
  return String(raw || '')
    .trim()
    .replace(/^["']+|["']+$/g, '')
    .replace(/\s+/g, ' ')
    .replace(/^L2R STUDY\s*-\s*/i, 'L2R STUDY - ')
    .toUpperCase();
}

function signAccessToken(nonce) {
  const sig = crypto.createHmac('sha256', AES_KEY).update(nonce).digest('hex');
  return `${nonce}.${sig}`;
}

function verifyAccessToken(token) {
  if (typeof token !== 'string') return false;
  const parts = token.split('.');
  if (parts.length !== 2) return false;
  const [nonce, sig] = parts;
  if (!nonce || !sig) return false;
  const expected = crypto.createHmac('sha256', AES_KEY).update(nonce).digest('hex');
  if (sig.length !== expected.length) return false;
  return crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(expected));
}

app.post('/api/access-key/verify', (req, res) => {
  res.setHeader('cache-control', 'no-store');
  const key = normalizeAccessKey(req.body?.key);
  if (!key || !VALID_ACCESS_KEYS.has(key)) {
    return res.status(403).json({ verified: false, error: 'Galat key hai! Sahi key daalein.' });
  }
  const nonce = crypto.randomBytes(12).toString('hex');
  return res.json({ verified: true, token: signAccessToken(nonce) });
});

app.get('/api/access-key/check', (req, res) => {
  res.setHeader('cache-control', 'no-store');
  const token = String(req.query.token || req.headers['x-access-token'] || '').trim();
  return res.json({ verified: verifyAccessToken(token) });
});

function extractAccessToken(req) {
  const fromHeader = String(req.headers['x-access-token'] || '').trim();
  if (fromHeader) return fromHeader;
  const fromQuery = String(req.query.access_token || '').trim();
  if (fromQuery) return fromQuery;
  const rawCookie = String(req.headers.cookie || '');
  const m = rawCookie.match(/(?:^|;\s*)l2r_access_token_v1=([^;]+)/);
  if (m) {
    try {
      return decodeURIComponent(m[1]).trim();
    } catch {
      return '';
    }
  }
  return '';
}

function requireAccessToken(req, res, next) {
  const token = extractAccessToken(req);
  if (!verifyAccessToken(token)) {
    res.setHeader('cache-control', 'no-store');
    return res.status(403).json({
      error: 'Batch access key verification required',
      needsAccessKey: true,
    });
  }
  return next();
}

/* ---------- Ephemeral ECDH + AES-256-GCM Transport Encryption ---------- */
const secSessions = new Map();
const SEC_TTL_MS = 2 * 60 * 60 * 1000;

function pruneSecSessions() {
  const now = Date.now();
  for (const [k, v] of secSessions.entries()) {
    if (!v || now - v.createdAt > SEC_TTL_MS) secSessions.delete(k);
  }
  if (secSessions.size > 5000) {
    const excess = secSessions.size - 4000;
    let i = 0;
    for (const k of secSessions.keys()) {
      secSessions.delete(k);
      if (++i >= excess) break;
    }
  }
}

app.post('/api/sec/handshake', (req, res) => {
  res.setHeader('cache-control', 'no-store');
  try {
    const clientPubB64 = String(req.body?.clientPub || '').trim();
    const clientPubBuf = Buffer.from(clientPubB64, 'base64');
    if (clientPubBuf.length !== 65 || clientPubBuf[0] !== 0x04) {
      return res.status(400).json({ error: 'Invalid public key' });
    }
    const ecdh = crypto.createECDH('prime256v1');
    ecdh.generateKeys();
    const shared = ecdh.computeSecret(clientPubBuf);
    const sid = crypto.randomBytes(16).toString('hex');
    const aesKey = crypto.createHash('sha256').update(shared).update(sid, 'utf8').digest();
    pruneSecSessions();
    secSessions.set(sid, { aesKey, createdAt: Date.now() });
    return res.json({ sid, serverPub: ecdh.getPublicKey('base64') });
  } catch {
    return res.status(400).json({ error: 'Handshake failed' });
  }
});

function getSecSession(req) {
  const sid = String(req.headers['x-sec-sid'] || '').trim();
  if (!sid) return null;
  const sess = secSessions.get(sid);
  if (!sess || Date.now() - sess.createdAt > SEC_TTL_MS) {
    if (sess) secSessions.delete(sid);
    return null;
  }
  return sess;
}

function requireSecSession(req, res, next) {
  if (!getSecSession(req)) {
    res.setHeader('cache-control', 'no-store');
    return res.status(403).json({
      error: 'Secure session required',
      needsHandshake: true,
    });
  }
  return next();
}

function sendSecJson(req, res, statusCode, payload) {
  const sess = getSecSession(req);
  if (!sess) {
    return res.status(statusCode).json(payload);
  }
  const iv = crypto.randomBytes(12);
  const cipher = crypto.createCipheriv('aes-256-gcm', sess.aesKey, iv);
  const pt = Buffer.from(JSON.stringify(payload), 'utf8');
  const enc = Buffer.concat([cipher.update(pt), cipher.final()]);
  const tag = cipher.getAuthTag();
  return res.status(statusCode).json({
    _enc: 1,
    iv: iv.toString('base64'),
    tag: tag.toString('base64'),
    data: enc.toString('base64'),
  });
}

// 1. Vidyagram Batches List (local data/batches.json first, saves upstream permanently)
app.get(['/api/batches', '/api/vd/batches'], async (req, res) => {
  try {
    const force = req.query.refresh === '1';
    const library = readLibrary();
    const customRows = Object.entries(library.courses || {}).map(([id, c]) => ({
      id,
      ...(c || {}),
    }));

    let rawBatches = !force ? readBatchesFile() : null;
    if (!rawBatches) {
      const resp = await fetchJsonWithTimeout(VD_BATCHES_URL, {
        headers: { Accept: 'application/json' },
      });
      if (resp.ok && Array.isArray(resp.json)) {
        rawBatches = resp.json;
        saveBatchesFile(rawBatches);
      } else {
        rawBatches = readBatchesFile() || [];
      }
    }

    const items = normalizeBatchRows([...customRows, ...rawBatches]);
    if (!items.length) {
      return res.status(502).json({ success: false, error: 'Failed to load Vidyagram batches' });
    }
    res.setHeader('cache-control', 'no-store');
    return sendSecJson(req, res, 200, { success: true, data: items });
  } catch (err) {
    console.error('Batches error:', err);
    return res.status(502).json({ success: false, error: 'Batches upstream failed' });
  }
});

// 2. Vidyagram Folder / Subjects / Classes / PDFs (checks saved data/library.json first, saves on load)
app.get('/api/vd', requireAccessToken, requireSecSession, async (req, res) => {
  try {
    const courseId = String(req.query.course_id || '').trim();
    if (!courseId) {
      return res.status(400).json({ state: 400, msg: 'Missing course_id' });
    }
    const force = req.query.refresh === '1';
    let pathArr = [];
    if (req.query.path) {
      try {
        const parsed = JSON.parse(String(req.query.path));
        if (Array.isArray(parsed)) pathArr = parsed.map(String);
      } catch {
        pathArr = [String(req.query.path)];
      }
    }
    const pathKey = JSON.stringify(pathArr);
    const folderKey = `${courseId}::${pathKey}`;
    const library = readLibrary();

    // Custom local course definition
    const customCourse = library.courses && library.courses[courseId];
    if (customCourse && customCourse.foldersByPath) {
      const node = customCourse.foldersByPath[pathKey] || { folders: [], classes: [], pdfs: [] };
      res.setHeader('cache-control', 'no-store');
      return sendSecJson(req, res, 200, { state: 200, data: node, _cached: true });
    }

    let payload = !force && library.folders[folderKey] ? library.folders[folderKey] : null;
    if (!payload) {
      const params = new URLSearchParams({ course_id: courseId });
      if (pathArr.length) params.set('path', pathKey);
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
      if (!resp.json) {
        if (library.folders[folderKey]) {
          payload = library.folders[folderKey];
        } else {
          return res.status(resp.status || 502).json({ error: 'Invalid folder response' });
        }
      } else if (resp.ok) {
        payload = resp.json;
        const toStore = structuredClone(payload);
        mutateLibrary((lib) => {
          lib.folders[folderKey] = toStore;
          const node = toStore && toStore.data ? toStore.data : toStore;
          if (node && Array.isArray(node.classes)) {
            for (const c of node.classes) {
              if (!c || typeof c !== 'object') continue;
              const cid = String(c.classId || c._id || c.courseClassId || '').trim();
              if (cid && hasPlayableMedia(c)) {
                const cleanClass = { ...sanitizeSharedRecord(c), savedAt: new Date().toISOString() };
                lib.classes[`${courseId}::${cid}`] = cleanClass;
                lib.classes[cid] = cleanClass;
              }
              for (const p of Array.isArray(c.classPdf) ? c.classPdf : []) {
                const pid = p && String(p.id || p._id || '').trim();
                const pUrl = p ? extractPdfUrl(p) : '';
                if (pid && /^https?:\/\//i.test(pUrl)) {
                  const cleanPdf = { ...sanitizeSharedRecord(p), savedAt: new Date().toISOString() };
                  lib.pdfs[`${courseId}::${pid}`] = cleanPdf;
                  lib.pdfs[pid] = cleanPdf;
                }
              }
            }
          }
          if (node && Array.isArray(node.pdfs)) {
            for (const p of node.pdfs) {
              const pid = p && String(p.id || p._id || '').trim();
              const pUrl = p ? extractPdfUrl(p) : '';
              if (pid && /^https?:\/\//i.test(pUrl)) {
                const cleanPdf = { ...sanitizeSharedRecord(p), savedAt: new Date().toISOString() };
                lib.pdfs[`${courseId}::${pid}`] = cleanPdf;
                lib.pdfs[pid] = cleanPdf;
              }
            }
          }
        });
      } else {
        res.setHeader('cache-control', 'no-store');
        return res.status(resp.status).json(resp.json);
      }
    }

    // Clone & enrich classes/pdfs with any permanently saved media links from library.json
    const enriched = structuredClone(payload);
    const d = enriched && enriched.data ? enriched.data : enriched;
    if (d && Array.isArray(d.classes)) {
      d.classes = d.classes.map((c) => {
        if (!c || typeof c !== 'object') return c;
        const cid = String(c.classId || c._id || c.courseClassId || '').trim();
        const savedClass = library.classes[`${courseId}::${cid}`] || library.classes[cid];
        const enrichedPdfs = Array.isArray(c.classPdf)
          ? c.classPdf.map((p) => {
              const pid = p && String(p.id || p._id || '').trim();
              const savedPdf = library.pdfs[`${courseId}::${pid}`] || library.pdfs[pid];
              const pdfUrl = savedPdf ? extractPdfUrl(savedPdf) : '';
              return /^https?:\/\//i.test(pdfUrl) ? { ...p, url: pdfUrl } : p;
            })
          : c.classPdf;
        if (savedClass && hasPlayableMedia(savedClass)) {
          return {
            ...c,
            localMedia: savedClass,
            classPdf: enrichedPdfs,
          };
        }
        return { ...c, classPdf: enrichedPdfs };
      });
    }
    if (d && Array.isArray(d.pdfs)) {
      d.pdfs = d.pdfs.map((p) => {
        const pid = p && String(p.id || p._id || '').trim();
        const savedPdf = library.pdfs[`${courseId}::${pid}`] || library.pdfs[pid];
        const pdfUrl = savedPdf ? extractPdfUrl(savedPdf) : '';
        return /^https?:\/\//i.test(pdfUrl) ? { ...p, url: pdfUrl } : p;
      });
    }

    res.setHeader('cache-control', 'no-store');
    return sendSecJson(req, res, 200, enriched);
  } catch (err) {
    console.error('Folder API error:', err);
    return res.status(502).json({ error: 'Failed to load folder content' });
  }
});

// 3. Key Status / Generate / Verify (persists verified key & session in data/library.json)
app.get('/api/vd/key/status', async (req, res) => {
  try {
    const deviceId = String(req.query.device_id || req.headers['x-device-id'] || '').trim();
    const library = readLibrary();
    res.setHeader('cache-control', 'no-store');

    if (deviceId && library.keys.verifiedDevices[deviceId]?.verified) {
      return res.json({ verified: true, device_id: deviceId, _cached: true });
    }
    const activeId = library.keys.activeDeviceId;
    if (activeId && library.keys.verifiedDevices[activeId]?.verified) {
      return res.json({ verified: true, device_id: activeId, _cached: true });
    }
    if (!deviceId) {
      return res.json({ verified: false });
    }

    const resp = await fetchBackend(`/api/key/status?device_id=${encodeURIComponent(deviceId)}`, {
      headers: { Accept: 'application/json' },
    });
    const data = resp.json ? decryptPayload(resp.json) : { verified: false };
    if (resp.ok && data && data.verified === true) {
      await mutateLibrary((lib) => saveVerifiedSession(lib, { deviceId }));
      return res.json({ ...data, device_id: deviceId });
    }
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

    const library = readLibrary();
    res.setHeader('cache-control', 'no-store');
    const cachedKey = library.keys.verifiedKeys[apiKey];
    if (cachedKey && cachedKey.verified) {
      const targetDevice = cachedKey.deviceId || library.keys.activeDeviceId || deviceId;
      await mutateLibrary((lib) =>
        saveVerifiedSession(lib, { apiKey, deviceId: targetDevice })
      );
      return res.json({
        verified: true,
        success: true,
        device_id: targetDevice,
        _cached: true,
      });
    }

    const resp = await fetchBackend('/api/key/verify', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({ device_id: deviceId, api_key: apiKey }),
    });
    const data = resp.json ? decryptPayload(resp.json) : { error: 'Invalid response' };
    if (resp.ok && data && !data.error) {
      await mutateLibrary((lib) => saveVerifiedSession(lib, { apiKey, deviceId }));
      return res.json({ ...data, verified: true, device_id: deviceId });
    }
    return res.status(resp.status).json(data);
  } catch (err) {
    console.error('Key verify error:', err);
    return res.status(502).json({ error: 'Verification request failed' });
  }
});

// 4. Class Video Details & PDF Details (checks saved JSON first; uses verified session & saves permanently)
app.get('/api/vd/:courseId/classes/:classId', requireAccessToken, requireSecSession, async (req, res) => {
  try {
    const { courseId, classId } = req.params;
    const force = req.query.refresh === '1';
    const cacheKey = `${courseId}::${classId}`;
    const library = readLibrary();

    if (!force) {
      const saved = library.classes[cacheKey] || library.classes[classId];
      if (saved && hasPlayableMedia(saved)) {
        res.setHeader('cache-control', 'no-store');
        return sendSecJson(req, res, 200, { data: saved, _cached: true });
      }
    }

    const deviceId = String(req.headers['x-device-id'] || req.query.device_id || '').trim();
    const resp = await fetchBackendWithVerifiedSession(
      `/api/vd/${encodeURIComponent(courseId)}/classes/${encodeURIComponent(classId)}`,
      deviceId,
      library
    );
    res.setHeader('cache-control', 'no-store');
    if (!resp || resp.status === 511) {
      return res.status(511).json({ error: 'unauthorized access', needsKey: true });
    }
    if (!resp.json) {
      return res.status(resp.status || 502).json({ error: 'Invalid class response' });
    }
    const data = decryptPayload(resp.json);
    const item = extractClassMediaItem(data);
    if (resp.ok && item && hasPlayableMedia(item)) {
      const record = { ...sanitizeSharedRecord(item), savedAt: new Date().toISOString() };
      await mutateLibrary((lib) => {
        lib.classes[cacheKey] = record;
        lib.classes[classId] = record;
        const attached = [
          ...(Array.isArray(record.classPdf) ? record.classPdf : []),
          ...(Array.isArray(record.class_pdfs) ? record.class_pdfs : []),
        ];
        for (const p of attached) {
          const pid = p && String(p.id || p._id || '').trim();
          const pUrl = p ? extractPdfUrl(p) : '';
          if (pid && /^https?:\/\//i.test(pUrl)) {
            const pdfRecord = { ...p, savedAt: record.savedAt };
            lib.pdfs[`${courseId}::${pid}`] = pdfRecord;
            lib.pdfs[pid] = pdfRecord;
          }
        }
      });
    }
    return sendSecJson(req, res, resp.status, data);
  } catch (err) {
    console.error('Class details error:', err);
    return res.status(502).json({ error: 'Failed to load class details' });
  }
});

app.get('/api/vd/:courseId/pdfs/:pdfId', requireAccessToken, requireSecSession, async (req, res) => {
  try {
    const { courseId, pdfId } = req.params;
    const force = req.query.refresh === '1';
    const cacheKey = `${courseId}::${pdfId}`;
    const library = readLibrary();

    if (!force) {
      const saved = library.pdfs[cacheKey] || library.pdfs[pdfId];
      const savedUrl = saved ? extractPdfUrl(saved) : '';
      if (/^https?:\/\//i.test(savedUrl)) {
        res.setHeader('cache-control', 'no-store');
        return sendSecJson(req, res, 200, { data: saved, _cached: true });
      }
    }

    const deviceId = String(req.headers['x-device-id'] || req.query.device_id || '').trim();
    const resp = await fetchBackendWithVerifiedSession(
      `/api/vd/${encodeURIComponent(courseId)}/pdfs/${encodeURIComponent(pdfId)}`,
      deviceId,
      library
    );
    res.setHeader('cache-control', 'no-store');
    if (!resp || resp.status === 511) {
      return res.status(511).json({ error: 'unauthorized access', needsKey: true });
    }
    if (!resp.json) {
      return res.status(resp.status || 502).json({ error: 'Invalid PDF response' });
    }
    const data = decryptPayload(resp.json);
    const item = extractClassMediaItem(data);
    const pdfUrl = item ? extractPdfUrl(item) : '';
    if (resp.ok && item && /^https?:\/\//i.test(pdfUrl)) {
      const record = { ...sanitizeSharedRecord(item), savedAt: new Date().toISOString() };
      await mutateLibrary((lib) => {
        lib.pdfs[cacheKey] = record;
        lib.pdfs[pdfId] = record;
      });
    }
    return sendSecJson(req, res, resp.status, data);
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
