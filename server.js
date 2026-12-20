import express from 'express';
import crypto from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT) || 3000;
const INDEX_FILE = path.join(__dirname, 'index.html');
const DATA_DIR = path.join(__dirname, 'data');
const RWA_BATCHES_FILE = path.join(DATA_DIR, 'rwa-batches.json');

const STUDYPANDA_RWA_BASE = (
  process.env.STUDYPANDA_RWA_BASE || 'https://studypanda.live'
).replace(/\/+$/, '');

const RWA_UA =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36';

const TOKEN_SECRET = process.env.ACCESS_TOKEN_SECRET
  ? Buffer.from(process.env.ACCESS_TOKEN_SECRET, 'utf8')
  : crypto.randomBytes(32);

/* ---------- File Helpers ---------- */
function ensureDataDir() {
  fs.mkdirSync(DATA_DIR, { recursive: true });
}

function writeJsonAtomicSync(filePath, data) {
  ensureDataDir();
  const tmpPath = `${filePath}.${process.pid}.${Date.now()}.tmp`;
  fs.writeFileSync(tmpPath, JSON.stringify(data, null, 2), 'utf8');
  fs.renameSync(tmpPath, filePath);
}

function readRwaBatchesFile() {
  try {
    const parsed = JSON.parse(fs.readFileSync(RWA_BATCHES_FILE, 'utf8'));
    return Array.isArray(parsed) ? parsed : null;
  } catch {
    return null;
  }
}

function saveRwaBatchesFile(rows) {
  if (!Array.isArray(rows) || !rows.length) return;
  try {
    writeJsonAtomicSync(RWA_BATCHES_FILE, rows);
  } catch (err) {
    console.error('RWA batches save error:', err);
  }
}

/* ---------- In-Memory TTL Cache ---------- */
const memCache = new Map();

function getCache(key) {
  const entry = memCache.get(key);
  if (!entry) return undefined;
  if (Date.now() > entry.exp) {
    memCache.delete(key);
    return undefined;
  }
  return entry.val;
}

function setCache(key, val, ttlMs) {
  if (memCache.size > 4000) {
    const now = Date.now();
    for (const [k, v] of memCache.entries()) {
      if (!v || now > v.exp) memCache.delete(k);
    }
    if (memCache.size > 3500) {
      let i = 0;
      for (const k of memCache.keys()) {
        memCache.delete(k);
        if (++i >= 1000) break;
      }
    }
  }
  memCache.set(key, { val, exp: Date.now() + ttlMs });
}

/* ---------- Safe URL Helpers ---------- */
function cleanHttpUrl(raw) {
  if (typeof raw !== 'string') return '';
  const trimmed = raw.trim();
  if (!trimmed) return '';
  try {
    const u = new URL(trimmed);
    if (u.protocol !== 'http:' && u.protocol !== 'https:') return '';
    return u.toString();
  } catch {
    return '';
  }
}

function isPrivateOrLocalIp(ip) {
  const kind = net.isIP(ip);
  if (kind === 4) {
    const parts = ip.split('.').map(Number);
    const [a, b] = parts;
    if (a === 0 || a === 10 || a === 127) return true;
    if (a === 169 && b === 254) return true;
    if (a === 172 && b >= 16 && b <= 31) return true;
    if (a === 192 && b === 168) return true;
    if (a === 100 && b >= 64 && b <= 127) return true;
    return false;
  }
  if (kind === 6) {
    const low = ip.toLowerCase();
    if (low === '::' || low === '::1') return true;
    if (low.startsWith('fc') || low.startsWith('fd') || low.startsWith('fe80:')) return true;
    if (low.startsWith('::ffff:')) {
      return isPrivateOrLocalIp(low.slice(7));
    }
    return false;
  }
  return false;
}

function isSafeProxyTarget(rawUrl) {
  try {
    const u = new URL(rawUrl);
    if (u.protocol !== 'http:' && u.protocol !== 'https:') return false;
    const host = u.hostname.toLowerCase().replace(/^\[|\]$/g, '');
    if (!host) return false;
    if (
      host === 'localhost' ||
      host.endsWith('.localhost') ||
      host.endsWith('.local') ||
      host.endsWith('.internal') ||
      host === 'metadata.google.internal'
    ) {
      return false;
    }
    if (net.isIP(host) && isPrivateOrLocalIp(host)) return false;
    return true;
  } catch {
    return false;
  }
}

function unwrapWorkerUrl(rawUrl) {
  if (typeof rawUrl !== 'string' || !rawUrl) return '';
  const trimmed = rawUrl.trim();
  try {
    const u = new URL(trimmed);
    if (u.hostname.endsWith('workers.dev')) {
      const inner = u.searchParams.get('url');
      if (inner && cleanHttpUrl(inner)) return inner.trim();
    }
    if (u.pathname === '/api/proxy/video' || u.pathname === '/api/proxy') {
      const inner = u.searchParams.get('url');
      if (inner && cleanHttpUrl(inner)) return inner.trim();
    }
  } catch {}
  return trimmed;
}

function extractYoutubeId(u) {
  if (typeof u !== 'string' || !u) return '';
  const t = u.trim();
  if (/^[A-Za-z0-9_-]{11}$/.test(t)) return t;
  const patterns = [
    /youtube\.com\/watch\?(?:[^#]*&)?v=([A-Za-z0-9_-]{6,})/i,
    /youtu\.be\/([A-Za-z0-9_-]{6,})/i,
    /youtube\.com\/embed\/([A-Za-z0-9_-]{6,})/i,
    /youtube\.com\/shorts\/([A-Za-z0-9_-]{6,})/i,
  ];
  for (const re of patterns) {
    const m = t.match(re);
    if (m) return m[1];
  }
  return '';
}

function parseCourseId(raw) {
  const s = String(raw || '').trim();
  const numeric = s.split('-')[0].trim();
  return /^\d+$/.test(numeric) ? numeric : s;
}

/* ---------- StudyPanda RWA Upstream Client ---------- */
async function fetchJsonWithTimeout(url, options = {}, timeoutMs = 18000) {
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

async function fetchRwaJson(apiPath, { ttlMs = 0, force = false } = {}) {
  const key = `rwa::${apiPath}`;
  if (!force && ttlMs > 0) {
    const hit = getCache(key);
    if (hit !== undefined) return hit;
  }
  const url = `${STUDYPANDA_RWA_BASE}${apiPath}`;
  const resp = await fetchJsonWithTimeout(
    url,
    {
      headers: {
        Accept: 'application/json',
        'User-Agent': RWA_UA,
        Referer: `${STUDYPANDA_RWA_BASE}/rwa`,
        Origin: STUDYPANDA_RWA_BASE,
      },
    },
    20000
  );
  if (resp.ok && resp.json && ttlMs > 0) {
    setCache(key, resp, ttlMs);
  }
  return resp;
}

function normalizeBatchRows(rawRows) {
  const seen = new Set();
  const items = [];
  for (const row of Array.isArray(rawRows) ? rawRows : []) {
    if (!row || typeof row !== 'object') continue;
    const rawId = row.id ?? row.batch_id ?? row.course_id ?? row.courseid;
    if (rawId == null) continue;
    const id = String(rawId).trim();
    if (!id || seen.has(id)) continue;
    seen.add(id);
    const title =
      [row.title, row.batch_name, row.course_name, row.name].find(
        (v) => typeof v === 'string' && v.trim() && v.trim().toLowerCase() !== 'null'
      ) || 'Untitled Batch';
    const banner =
      [row.thumbnail, row.banner, row.course_thumbnail, row.image].map(cleanHttpUrl).find(Boolean) ||
      '';
    items.push({
      id,
      slug: typeof row.slug === 'string' ? row.slug : '',
      title: title.trim(),
      banner,
      exam: typeof row.exam === 'string' ? row.exam.trim() : '',
      price: row.price != null ? String(row.price).trim() : '',
      access: typeof row.access === 'string' ? row.access.trim() : '',
      validityLabel: typeof row.validityLabel === 'string' ? row.validityLabel.trim() : '',
      hasDemo: row.hasDemo === true,
    });
  }
  return items;
}

async function getRwaBatches(force = false) {
  const cacheKey = 'rwa::batches_list';
  if (!force) {
    const cached = getCache(cacheKey);
    if (cached && cached.length) return cached;
  }
  try {
    const resp = await fetchRwaJson('/api/rwa/batches', { force: true, ttlMs: 0 });
    const raw = Array.isArray(resp.json)
      ? resp.json
      : Array.isArray(resp.json?.data)
        ? resp.json.data
        : [];
    const items = normalizeBatchRows(raw);
    if (items.length) {
      setCache(cacheKey, items, 10 * 60 * 1000);
      saveRwaBatchesFile(raw);
      return items;
    }
  } catch (err) {
    console.error('RWA batches fetch error:', err?.message || err);
  }
  const fileRows = readRwaBatchesFile();
  if (fileRows && fileRows.length) {
    const items = normalizeBatchRows(fileRows);
    setCache(cacheKey, items, 2 * 60 * 1000);
    return items;
  }
  return [];
}

async function getRwaSubjects(courseId, force = false) {
  const cid = parseCourseId(courseId);
  const resp = await fetchRwaJson(
    `/api/rwa/get/allsubjectfrmlivecourseclass?courseid=${encodeURIComponent(cid)}`,
    { ttlMs: 5 * 60 * 1000, force }
  );
  const arr = Array.isArray(resp.json?.data)
    ? resp.json.data
    : Array.isArray(resp.json?.decodedResponse)
      ? resp.json.decodedResponse
      : Array.isArray(resp.json)
        ? resp.json
        : [];
  return arr
    .filter((s) => s && (s.subjectid || s.subject_name))
    .map((s, idx) => ({
      id: String(s.subjectid ?? '').trim(),
      name: String(s.subject_name || s.name || `Subject ${idx + 1}`).trim(),
      videos: Number(s.lesson_count ?? s.video_count ?? 0) || 0,
      pdfs: Number(s.pdf_count ?? 0) || 0,
      image: cleanHttpUrl(s.subject_logo || s.image || ''),
      position: Number.isFinite(Number(s.sortingparam)) ? Number(s.sortingparam) : idx,
    }))
    .sort((a, b) => a.position - b.position);
}

async function getRwaTopics(courseId, subjectId, force = false) {
  const cid = parseCourseId(courseId);
  const resp = await fetchRwaJson(
    `/api/rwa/get/alltopicfrmlivecourseclass?courseid=${encodeURIComponent(cid)}&subjectid=${encodeURIComponent(subjectId)}&start=-3`,
    { ttlMs: 5 * 60 * 1000, force }
  );
  const arr = Array.isArray(resp.json?.data)
    ? resp.json.data
    : Array.isArray(resp.json?.decodedResponse)
      ? resp.json.decodedResponse
      : Array.isArray(resp.json)
        ? resp.json
        : [];
  return arr
    .filter((t) => t && (t.topicid || t.topic_name))
    .map((t, idx) => ({
      id: String(t.topicid ?? '').trim(),
      name: String(t.topic_name || t.name || `Topic ${idx + 1}`).trim(),
      videos: Number(t.lesson_count ?? t.video_count ?? 0) || 0,
      pdfs: Number(t.pdf_count ?? 0) || 0,
      image: cleanHttpUrl(t.topic_logo || t.image || ''),
      position: Number.isFinite(Number(t.sortingparam)) ? Number(t.sortingparam) : idx,
    }))
    .sort((a, b) => a.position - b.position);
}

async function getRwaTopicItems(courseId, subjectId, topicId, force = false) {
  const cid = parseCourseId(courseId);
  const resp = await fetchRwaJson(
    `/api/rwa/get/livecourseclassbycoursesubtopconceptapiv3?courseid=${encodeURIComponent(cid)}&subjectid=${encodeURIComponent(subjectId)}&topicid=${encodeURIComponent(topicId || '')}&conceptid=&start=-1`,
    { ttlMs: 3 * 60 * 1000, force }
  );
  const arr = Array.isArray(resp.json?.data)
    ? resp.json.data
    : Array.isArray(resp.json?.decodedResponse)
      ? resp.json.decodedResponse
      : Array.isArray(resp.json)
        ? resp.json
        : [];
  return arr
    .slice()
    .sort((a, b) => Number(a?.sortingparam || 0) - Number(b?.sortingparam || 0));
}

async function getRwaLiveClassesGlobal(force = false) {
  const resp = await fetchRwaJson('/api/rwa/hub?action=live_classes', {
    ttlMs: 60 * 1000,
    force,
  });
  return Array.isArray(resp.json?.items) ? resp.json.items : [];
}

async function getRwaCourseExtras(courseId, force = false) {
  const cid = parseCourseId(courseId);
  const resp = await fetchRwaJson(
    `/api/rwa/hub?action=course_extras&courseId=${encodeURIComponent(cid)}`,
    { ttlMs: 5 * 60 * 1000, force }
  );
  const data = resp.json && typeof resp.json === 'object' ? resp.json : {};
  return {
    demoLessons: Array.isArray(data.demoLessons) ? data.demoLessons : [],
    testSeries: Array.isArray(data.testSeries) ? data.testSeries : [],
    links: Array.isArray(data.links) ? data.links : [],
  };
}

async function getRwaCourseLive(courseId, force = false) {
  const cid = parseCourseId(courseId);
  const [courseLiveResp, globalLive] = await Promise.all([
    fetchRwaJson(
      `/api/rwa/get/live_upcoming_course_classv2?courseid=${encodeURIComponent(cid)}&start=-1`,
      { ttlMs: 60 * 1000, force }
    ).catch(() => null),
    getRwaLiveClassesGlobal(force).catch(() => []),
  ]);

  const rawData = courseLiveResp?.json?.data || {};
  const liveArr = Array.isArray(rawData.live) ? rawData.live : [];
  const upcomingArr = Array.isArray(rawData.upcoming) ? rawData.upcoming : [];

  const seen = new Set();
  const out = [];
  const push = (row, idx) => {
    if (!row || typeof row !== 'object') return;
    const id = String(row.id ?? row.video_id ?? '').trim();
    if (!id || seen.has(id)) return;
    seen.add(id);
    const status = String(row.status || '').toLowerCase();
    const isLiveNow = status === 'live' || (row.is_live === 1 && status !== 'upcoming' && status !== 'completed');
    const isUpcoming = status === 'upcoming';
    out.push({
      classId: id,
      title: String(row.Title || row.title || 'Live Class').trim(),
      teacherName: String(row.teacherName || '').trim(),
      image: cleanHttpUrl(row.thumbnail || row.thumbnailUrl || ''),
      duration: Number(row.duration) || (Number(row.durationMin) ? Number(row.durationMin) * 60 : 0),
      isLive: isLiveNow || isUpcoming,
      liveStatus: isLiveNow ? 'live' : isUpcoming ? 'upcoming' : 'completed',
      dateText: String(row.date_and_time || row.startsAt || '').trim(),
      ytFlag: Number(row.ytFlag || 0),
      isLiveHub: true,
      recordingReady: row.recordingReady === true,
      classPdf: Array.isArray(row.pdfs)
        ? row.pdfs
            .filter((p) => p && cleanHttpUrl(p.url))
            .map((p, pidx) => ({
              id: String(p.id || `${id}_pdf_${pidx}`),
              title: String(p.title || p.name || 'Class PDF').trim(),
              url: cleanHttpUrl(p.url),
            }))
        : [],
      position: idx,
    });
  };

  liveArr.forEach((r, i) => push({ ...r, status: r.status || 'live' }, i));
  upcomingArr.forEach((r, i) => push({ ...r, status: r.status || 'upcoming' }, liveArr.length + i));
  globalLive
    .filter((item) => String(item?.courseId || '').split('-')[0] === cid)
    .forEach((item, i) => push(item, liveArr.length + upcomingArr.length + i));

  return out;
}

function normalizeFolderItems(rawItems) {
  const classes = [];
  const pdfs = [];
  rawItems.forEach((item, idx) => {
    if (!item || typeof item !== 'object') return;
    const id = String(item.id ?? item.video_id ?? '').trim();
    if (!id) return;
    const mtype = String(item.material_type || '').toUpperCase();
    const title = String(item.Title || item.title || 'Untitled').trim();
    const thumb = cleanHttpUrl(item.thumbnail || item.thumbnailUrl || item.image || '');
    const pdf1 = cleanHttpUrl(item.pdf_link || item.pdf1 || '');
    const pdf2 = cleanHttpUrl(item.pdf_link2 || item.pdf2 || '');
    const pdfCount = Number(item.pdf_count || 0) || 0;

    if (mtype === 'PDF' || item.has_video === false) {
      pdfs.push({
        id,
        title,
        teacherName: String(item.teacherName || '').trim(),
        url: pdf1 || pdf2 || '',
        pdf_link: pdf1 || pdf2 || '',
        image: thumb,
        position: idx,
      });
      return;
    }

    const classPdf = [];
    if (pdf1) classPdf.push({ id: `${id}_pdf1`, title: `${title} (PDF 1)`, url: pdf1 });
    if (pdf2) classPdf.push({ id: `${id}_pdf2`, title: `${title} (PDF 2)`, url: pdf2 });
    if (!classPdf.length && pdfCount > 0) {
      for (let slot = 1; slot <= Math.min(pdfCount, 4); slot++) {
        classPdf.push({
          id: slot === 1 ? id : `${id}__slot_${slot}`,
          title: pdfCount > 1 ? `Class Notes PDF ${slot}` : 'Class Notes PDF',
          url: '',
        });
      }
    }

    classes.push({
      classId: id,
      title,
      teacherName: String(item.teacherName || '').trim(),
      duration: Number(item.duration) || 0,
      isLive: item.isLive === true || item.is_live === 1,
      image: thumb,
      ytFlag: Number(item.ytFlag || item.ytFlagWeb || 0),
      video_id: typeof item.video_id === 'string' ? item.video_id : '',
      classPdf,
      pdfCount,
      position: idx,
    });
  });

  return { classes, pdfs };
}

function normalizeName(s) {
  return String(s || '').trim().toLowerCase().replace(/\s+/g, ' ');
}

function findFolderMatch(list, rawKey) {
  if (!rawKey) return null;
  const key = String(rawKey).trim();
  const byId = list.find((x) => x.id && x.id === key);
  if (byId) return byId;
  const norm = normalizeName(key);
  const byExact = list.find((x) => normalizeName(x.name) === norm);
  if (byExact) return byExact;
  return list.find((x) => normalizeName(x.name).includes(norm)) || null;
}

/* ---------- Express App ---------- */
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
  const sig = crypto.createHmac('sha256', TOKEN_SECRET).update(nonce).digest('hex');
  return `${nonce}.${sig}`;
}

function verifyAccessToken(token) {
  if (typeof token !== 'string') return false;
  const parts = token.split('.');
  if (parts.length !== 2) return false;
  const [nonce, sig] = parts;
  if (!nonce || !sig) return false;
  const expected = crypto.createHmac('sha256', TOKEN_SECRET).update(nonce).digest('hex');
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

/* ---------- 1. RWA Batches List ---------- */
app.get(['/api/batches', '/api/vd/batches'], async (req, res) => {
  try {
    const force = req.query.refresh === '1';
    const items = await getRwaBatches(force);
    if (!items.length) {
      return res.status(502).json({ success: false, error: 'Failed to load RWA batches from StudyPanda' });
    }
    res.setHeader('cache-control', 'no-store');
    return sendSecJson(req, res, 200, { success: true, data: items });
  } catch (err) {
    console.error('Batches error:', err);
    return res.status(502).json({ success: false, error: 'Batches upstream failed' });
  }
});

/* ---------- Global Live Classes (RWA Hub) ---------- */
app.get('/api/rwa/live', async (req, res) => {
  try {
    const force = req.query.refresh === '1';
    const items = await getRwaLiveClassesGlobal(force);
    res.setHeader('cache-control', 'no-store');
    return res.json({ success: true, items });
  } catch (err) {
    console.error('Global live error:', err);
    return res.status(502).json({ success: false, items: [] });
  }
});

/* ---------- 2. RWA Folder / Subjects / Topics / Classes / PDFs ---------- */
app.get('/api/vd', requireAccessToken, requireSecSession, async (req, res) => {
  try {
    const courseId = parseCourseId(req.query.course_id);
    if (!courseId) {
      return res.status(400).json({ state: 400, msg: 'Missing course_id' });
    }
    const force = req.query.refresh === '1';
    let pathArr = [];
    if (req.query.path) {
      try {
        const parsed = JSON.parse(String(req.query.path));
        if (Array.isArray(parsed)) pathArr = parsed.map((x) => String(x).trim()).filter(Boolean);
      } catch {
        pathArr = [String(req.query.path).trim()].filter(Boolean);
      }
    }

    const reqSubjectId = String(req.query.subject_id || '').trim();
    const reqTopicId = String(req.query.topic_id || '').trim();

    // ROOT: subjects + live classes + demo lessons + course links + test series
    if (pathArr.length === 0) {
      const [subjects, liveClasses, extras] = await Promise.all([
        getRwaSubjects(courseId, force).catch(() => []),
        getRwaCourseLive(courseId, force).catch(() => []),
        getRwaCourseExtras(courseId, force).catch(() => ({
          demoLessons: [],
          testSeries: [],
          links: [],
        })),
      ]);

      const folders = subjects.map((s) => ({
        id: s.id,
        name: s.name,
        videos: s.videos,
        pdfs: s.pdfs,
        image: s.image,
        position: s.position,
      }));

      if (extras.demoLessons.length > 0) {
        const demoThumb = extras.demoLessons
          .map((d) => cleanHttpUrl(d?.thumbnailUrl || d?.thumbnail || ''))
          .find(Boolean);
        folders.unshift({
          id: '__demo__',
          name: 'Demo Classes',
          videos: extras.demoLessons.length,
          pdfs: 0,
          image: demoThumb || '',
          isDemo: true,
          position: -1,
        });
      }

      const links = extras.links
        .filter((l) => l && cleanHttpUrl(l.url))
        .map((l) => ({
          name: String(l.name || l.title || 'Course Link').trim(),
          url: cleanHttpUrl(l.url),
          image: cleanHttpUrl(l.imageUrl || ''),
        }));

      const testSeries = extras.testSeries
        .filter((t) => t && (t.id || t.title))
        .map((t) => ({
          id: String(t.id || ''),
          title: String(t.title || t.name || 'Test Series').trim(),
          image: cleanHttpUrl(t.thumbnailUrl || t.imageUrl || ''),
        }));

      res.setHeader('cache-control', 'no-store');
      return sendSecJson(req, res, 200, {
        state: 200,
        data: {
          path: [],
          folders,
          classes: liveClasses,
          pdfs: [],
          links,
          testSeries,
        },
      });
    }

    // Virtual Demo Classes Folder
    if (pathArr.length === 1 && (pathArr[0] === 'Demo Classes' || reqSubjectId === '__demo__')) {
      const extras = await getRwaCourseExtras(courseId, force);
      const classes = extras.demoLessons
        .filter((d) => d && d.id)
        .map((d, idx) => {
          const id = String(d.id).trim();
          const pdfCount = Number(d.pdfCount || 0) || 0;
          const classPdf = [];
          for (let slot = 1; slot <= Math.min(pdfCount, 4); slot++) {
            classPdf.push({
              id: slot === 1 ? id : `${id}__slot_${slot}`,
              title: pdfCount > 1 ? `Demo Notes PDF ${slot}` : 'Demo Notes PDF',
              url: '',
            });
          }
          return {
            classId: id,
            title: String(d.title || 'Demo Class').trim(),
            teacherName: '',
            duration: 0,
            isLive: false,
            image: cleanHttpUrl(d.thumbnailUrl || d.thumbnail || ''),
            classPdf,
            pdfCount,
            isDemo: true,
            position: idx,
          };
        });

      res.setHeader('cache-control', 'no-store');
      return sendSecJson(req, res, 200, {
        state: 200,
        data: {
          path: pathArr,
          folders: [],
          classes,
          pdfs: [],
        },
      });
    }

    // LEVEL 1: Subject -> Topics (or direct items if no topics)
    const subjects = await getRwaSubjects(courseId, force);
    const subject =
      (reqSubjectId && subjects.find((s) => s.id === reqSubjectId)) ||
      findFolderMatch(subjects, pathArr[0]);
    if (!subject) {
      res.setHeader('cache-control', 'no-store');
      return sendSecJson(req, res, 200, {
        state: 200,
        data: { path: pathArr, folders: [], classes: [], pdfs: [] },
      });
    }

    if (pathArr.length === 1) {
      const topics = await getRwaTopics(courseId, subject.id, force);
      if (topics.length > 0) {
        res.setHeader('cache-control', 'no-store');
        return sendSecJson(req, res, 200, {
          state: 200,
          data: {
            path: pathArr,
            subjectId: subject.id,
            folders: topics,
            classes: [],
            pdfs: [],
          },
        });
      }
      const rawItems = await getRwaTopicItems(courseId, subject.id, '', force);
      const { classes, pdfs } = normalizeFolderItems(rawItems);
      res.setHeader('cache-control', 'no-store');
      return sendSecJson(req, res, 200, {
        state: 200,
        data: {
          path: pathArr,
          subjectId: subject.id,
          folders: [],
          classes,
          pdfs,
        },
      });
    }

    // LEVEL 2: Subject -> Topic -> Videos & PDFs
    const topics = await getRwaTopics(courseId, subject.id, force);
    const topic =
      (reqTopicId && topics.find((t) => t.id === reqTopicId)) ||
      findFolderMatch(topics, pathArr[1]);

    const rawItems = await getRwaTopicItems(courseId, subject.id, topic ? topic.id : '', force);
    const { classes, pdfs } = normalizeFolderItems(rawItems);

    res.setHeader('cache-control', 'no-store');
    return sendSecJson(req, res, 200, {
      state: 200,
      data: {
        path: pathArr,
        subjectId: subject.id,
        topicId: topic ? topic.id : '',
        folders: [],
        classes,
        pdfs,
      },
    });
  } catch (err) {
    console.error('Folder API error:', err);
    return res.status(502).json({ error: 'Failed to load RWA folder content' });
  }
});

/* ---------- 3. Key Status (StudyPanda RWA needs no Vidyagram 24h key) ---------- */
app.get('/api/vd/key/status', (_req, res) => {
  res.setHeader('cache-control', 'no-store');
  return res.json({ verified: true, mode: 'studypanda-rwa' });
});

app.get('/api/vd/key/generate', (_req, res) => {
  res.setHeader('cache-control', 'no-store');
  return res.json({ verified: true, short_link: '' });
});

app.post('/api/vd/key/verify', (_req, res) => {
  res.setHeader('cache-control', 'no-store');
  return res.json({ verified: true, success: true });
});

/* ---------- 4. RWA Class Video Details & PDF Details ---------- */
function normalizeRwaDetailsPayload(raw, fallbackTitle = 'Lecture') {
  const d = raw && raw.data && typeof raw.data === 'object' ? raw.data : raw || {};
  const title = String(d.title || d.Title || fallbackTitle).trim();
  const thumbnail = cleanHttpUrl(d.thumbnail || d.image || '');

  const qualities = [];
  const addQuality = (quality, rawUrl) => {
    const u = cleanHttpUrl(unwrapWorkerUrl(rawUrl));
    if (!u) return;
    if (!qualities.some((x) => x.url === u)) {
      qualities.push({
        quality: String(quality || 'HD Stream').trim(),
        url: u,
        format: /\.m3u8(\?|#|$)/i.test(u)
          ? 'm3u8'
          : /\.(mp4|m4v|webm|mov|mkv)(\?|#|$)/i.test(u)
            ? 'mp4'
            : '',
      });
    }
  };

  if (Array.isArray(d.qualities)) {
    for (const q of d.qualities) {
      if (q && typeof q.url === 'string') {
        addQuality(q.quality || q.label || 'HD Stream', q.url);
      }
    }
  }
  const directUrl = cleanHttpUrl(unwrapWorkerUrl(d.directUrl || d.streamUrl || d.hlsUrl || d.url || ''));
  if (directUrl) addQuality('HD Stream', directUrl);

  const ytId =
    extractYoutubeId(d.youtube_id || d.yt_id || '') ||
    extractYoutubeId(d.video_id || '') ||
    extractYoutubeId(directUrl);

  const classPdfs = [];
  const addPdf = (name, rawUrl) => {
    const u = cleanHttpUrl(unwrapWorkerUrl(rawUrl));
    if (!u) return;
    if (!classPdfs.some((p) => p.url === u)) {
      classPdfs.push({
        name: String(name || `Class Notes ${classPdfs.length + 1}`).trim(),
        url: u,
      });
    }
  };
  if (Array.isArray(d.pdfs)) {
    d.pdfs.forEach((p, idx) => {
      if (p && typeof p.url === 'string') {
        const label =
          d.pdfs.length > 1
            ? `${p.title || title} (PDF ${idx + 1})`
            : p.title || title || 'Class Notes PDF';
        addPdf(label, p.url);
      }
    });
  }
  if (d.pdf1) addPdf(`${title} (PDF 1)`, d.pdf1);
  if (d.pdf2) addPdf(`${title} (PDF 2)`, d.pdf2);

  return {
    Title: title,
    title,
    thumbnail,
    download_link: directUrl || (qualities[0] ? qualities[0].url : ''),
    video_url: directUrl || (qualities[0] ? qualities[0].url : ''),
    qualities,
    video_id: ytId || '',
    pdf_link: cleanHttpUrl(d.pdf1 || (classPdfs[0] ? classPdfs[0].url : '')),
    pdf_link2: cleanHttpUrl(d.pdf2 || (classPdfs[1] ? classPdfs[1].url : '')),
    class_pdfs: classPdfs,
    videoStatus: String(d.videoStatus || ''),
    code: String(raw?.code || ''),
    message: String(raw?.message || ''),
  };
}

app.get('/api/vd/:courseId/classes/:classId', requireAccessToken, requireSecSession, async (req, res) => {
  try {
    const courseId = parseCourseId(req.params.courseId);
    const classId = String(req.params.classId || '').trim();
    const force = req.query.refresh === '1';
    const isLiveReq = req.query.live === '1';

    if (!courseId || !classId) {
      return res.status(400).json({ error: 'Invalid courseId or classId' });
    }

    const qs = new URLSearchParams({ course_id: courseId, video_id: classId });
    if (req.query.subject_id) qs.set('subject_id', String(req.query.subject_id));
    if (req.query.topic_id) qs.set('topic_id', String(req.query.topic_id));

    const detailsResp = await fetchRwaJson(`/api/rwa/details?${qs.toString()}`, {
      ttlMs: isLiveReq ? 15 * 1000 : 10 * 60 * 1000,
      force,
    });

    let normalized = detailsResp.json ? normalizeRwaDetailsPayload(detailsResp.json) : null;
    const hasVideo =
      normalized &&
      ((normalized.qualities && normalized.qualities.length > 0) ||
        normalized.download_link ||
        normalized.video_id);

    // If live class or missing stream URL, check StudyPanda live_access endpoint
    if (isLiveReq || !hasVideo) {
      try {
        const liveResp = await fetchRwaJson(
          `/api/rwa/hub?action=live_access&id=${encodeURIComponent(classId)}&courseId=${encodeURIComponent(courseId)}`,
          { ttlMs: 15 * 1000, force }
        );
        const liveJson = liveResp.json || {};
        const liveUrl = cleanHttpUrl(
          liveJson?.video?.url ||
            liveJson?.streamUrl ||
            liveJson?.hlsUrl ||
            liveJson?.video?.hlsUrl ||
            liveJson?.playbackUrl ||
            ''
        );
        if (liveUrl) {
          if (!normalized) normalized = normalizeRwaDetailsPayload({ data: {} }, 'Live Class');
          normalized.download_link = liveUrl;
          normalized.video_url = liveUrl;
          normalized.qualities = [
            {
              quality: 'LIVE Stream',
              url: liveUrl,
              format: /\.m3u8(\?|#|$)/i.test(liveUrl) ? 'm3u8' : '',
            },
            ...normalized.qualities.filter((q) => q.url !== liveUrl),
          ];
          normalized.isLiveStream = true;
        } else if (!hasVideo && liveJson?.error?.code === 'LIVE_NOT_STARTED') {
          res.setHeader('cache-control', 'no-store');
          return sendSecJson(req, res, 200, {
            data: {
              ...(normalized || { Title: 'Live Class', class_pdfs: [] }),
              upcoming: true,
              message: 'Yeh live class abhi shuru nahi hui hai. Time hone par yahan live chalegi.',
            },
          });
        }
      } catch (err) {
        console.error('Live access check failed:', err?.message || err);
      }
    }

    if (!normalized) {
      return res.status(detailsResp.status || 502).json({ error: 'Class details load nahi hui.' });
    }

    res.setHeader('cache-control', 'no-store');
    return sendSecJson(req, res, 200, { data: normalized });
  } catch (err) {
    console.error('Class details error:', err);
    return res.status(502).json({ error: 'Failed to load class details' });
  }
});

app.get('/api/vd/:courseId/pdfs/:pdfId', requireAccessToken, requireSecSession, async (req, res) => {
  try {
    const courseId = parseCourseId(req.params.courseId);
    const rawPdfId = String(req.params.pdfId || '').trim();
    const force = req.query.refresh === '1';

    let pdfId = rawPdfId;
    let slot = 1;
    const slotMatch = rawPdfId.match(/^(.+)__slot_(\d+)$/);
    if (slotMatch) {
      pdfId = slotMatch[1];
      slot = Math.max(1, parseInt(slotMatch[2], 10) || 1);
    }

    const resp = await fetchRwaJson(
      `/api/rwa/details?course_id=${encodeURIComponent(courseId)}&video_id=${encodeURIComponent(pdfId)}`,
      { ttlMs: 10 * 60 * 1000, force }
    );
    if (!resp.json) {
      return res.status(resp.status || 502).json({ error: 'Invalid PDF response' });
    }

    const norm = normalizeRwaDetailsPayload(resp.json, 'Class PDF');
    const chosen =
      (norm.class_pdfs[slot - 1] && norm.class_pdfs[slot - 1].url) ||
      (slot === 2 ? norm.pdf_link2 : norm.pdf_link) ||
      (norm.class_pdfs[0] && norm.class_pdfs[0].url) ||
      '';

    if (!chosen) {
      return res.status(404).json({ error: 'PDF link nahi mila.' });
    }

    res.setHeader('cache-control', 'no-store');
    return sendSecJson(req, res, 200, {
      data: {
        id: rawPdfId,
        title: norm.title,
        pdf_link: chosen,
        url: chosen,
        pdfs: norm.class_pdfs,
      },
    });
  } catch (err) {
    console.error('PDF details error:', err);
    return res.status(502).json({ error: 'Failed to load PDF details' });
  }
});

/* ---------- 5. Media & PDF Proxy (HLS rewriting, Range support, safe targets) ---------- */
function isLikelyM3u8Url(u) {
  return /\.m3u8(\?|#|$)/i.test(u);
}

function isBinarySegmentUrl(u) {
  return /\.(ts|m4s|mp4|m4v|webm|mov|mkv|aac|mp3|pdf|png|jpg|jpeg|webp|gif|key|bin)(\?|#|$)/i.test(u);
}

app.get('/api/vd/proxy', async (req, res) => {
  const rawTarget = String(req.query.url || '').trim();
  const target = unwrapWorkerUrl(rawTarget);
  if (!isSafeProxyTarget(target)) {
    return res.status(400).json({ error: 'Invalid or disallowed url' });
  }

  const ac = new AbortController();
  res.on('close', () => {
    if (!res.writableEnded) ac.abort();
  });

  try {
    const rawRef = String(req.query.ref || '').trim();
    const explicitRef = rawRef && isSafeProxyTarget(rawRef) ? rawRef : '';
    const baseHeaders = {
      'User-Agent': RWA_UA,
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
      const fallbacks = [
        '',
        `${STUDYPANDA_RWA_BASE}/`,
        'https://rojgarwithankit.co.in/',
        'https://appx-play.akamai.net.in/',
        'https://hranker.com/',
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
    if (!isSafeProxyTarget(finalUrl)) {
      try {
        upstreamRes.body?.cancel?.().catch(() => {});
      } catch {}
      return res.status(400).json({ error: 'Redirect target disallowed' });
    }

    const ct = upstreamRes.headers.get('content-type') || '';
    const m3u8ByHeaderOrUrl =
      /mpegurl/i.test(ct) || isLikelyM3u8Url(finalUrl) || isLikelyM3u8Url(target);
    const maybeTextPlaylist =
      !m3u8ByHeaderOrUrl && !isBinarySegmentUrl(finalUrl) && /text\/plain/i.test(ct);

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
        res.setHeader('content-type', 'application/vnd.apple.mpegurl; charset=utf-8');
        res.setHeader('cache-control', 'no-store');
        return res.send(rewritten);
      }

      res.status(upstreamRes.status);
      if (ct) res.setHeader('content-type', ct);
      res.setHeader('cache-control', 'no-store');
      return res.send(playlist);
    }

    res.status(upstreamRes.status);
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

// Fallback for unknown API/routes
app.use((_req, res) => {
  res.status(404).json({ error: 'Not found' });
});

const server = app.listen(PORT, '0.0.0.0', () => {
  console.log(`Server listening on http://0.0.0.0:${PORT} (upstream: ${STUDYPANDA_RWA_BASE})`);
});

const shutdown = () => {
  server.close(() => process.exit(0));
  if (typeof server.closeAllConnections === 'function') {
    server.closeAllConnections();
  }
};

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
