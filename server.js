'use strict';
/* LUMEN — 게임 정적 파일 + 탈출 랭킹 API (Render 배포용, 외부 의존성은 Postgres 드라이버 pg 하나뿐)

   저장소
   - DATABASE_URL 이 있으면 Postgres 에 영구 저장 (Render Postgres, Neon, Supabase 등 아무 Postgres)
   - 없으면 data/ranking.json 파일에 저장 (로컬 개발용. Render 무료 인스턴스는 재시작 때 파일이 사라진다)

   규칙: 옥상까지 전 층을 깨고 탈출한 기록만 등재. 플레이어(브라우저)당 최고 기록 1개, 총 시간이 짧은 순. */
const http = require('http'), fs = require('fs'), path = require('path'), zlib = require('zlib'), crypto = require('crypto');

const PORT = Number(process.env.PORT) || 3000;
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || '';
const DATABASE_URL = process.env.DATABASE_URL || '';
const DATA_FILE = path.join(process.env.DATA_DIR || path.join(__dirname, 'data'), 'ranking.json');
const FLOORS = 8;                        // 전체 층 수 (index.html 의 FLOORS 와 같아야 한다)
const MIN_TIME_MS = 180 * 1000;          // 8개 층을 이보다 빨리 깨는 것은 불가능 → 조작으로 보고 거부
const MAX_TIME_MS = 48 * 3600 * 1000;
const TOP_LIMIT = 100, MAX_PLAYERS = 20000;
const PAGES = { '/': 'index.html', '/index.html': 'index.html', '/admin': 'admin.html' };

/* ───────── 저장소 ───────── */
class FileStore {
  constructor(file) { this.file = file; this.durable = false; this.timer = null; this.snapshot = null; }
  async init() {}
  async load() { try { return JSON.parse(await fs.promises.readFile(this.file, 'utf8')); } catch (_) { return []; } }
  async save() { this._queue(); }
  async remove() { this._queue(); }
  _queue() { if (!this.timer) this.timer = setTimeout(() => this.flush().catch((e) => console.error('[store] 파일 저장 실패:', e.message)), 300); }
  async flush() {
    clearTimeout(this.timer); this.timer = null;
    await fs.promises.mkdir(path.dirname(this.file), { recursive: true });
    const tmp = this.file + '.tmp';
    await fs.promises.writeFile(tmp, JSON.stringify(this.snapshot()));
    await fs.promises.rename(tmp, this.file);
  }
  async close() { if (this.timer) await this.flush(); }
}

function pgSsl(url) {
  const mode = (process.env.PGSSL || '').toLowerCase(); // disable | require | no-verify (기본: 자동)
  if (mode === 'disable') return false;
  if (mode === 'no-verify') return { rejectUnauthorized: false };
  if (mode === 'require') return { rejectUnauthorized: true };
  if (/[?&]sslmode=/.test(url)) return undefined; // 주소에 적혀 있으면 pg 가 처리
  let host = '';
  try { host = new URL(url).hostname; } catch (_) {}
  // Render 내부 주소(dpg-xxxx 처럼 점이 없는 호스트)와 로컬은 TLS 없이, 그 밖의 외부 주소는 TLS 로 접속
  return !host.includes('.') || host === '127.0.0.1' ? false : { rejectUnauthorized: true };
}

class PgStore {
  constructor(url) {
    const { Pool } = require('pg');
    this.durable = true;
    this.pool = new Pool({ connectionString: url, ssl: pgSsl(url), max: 3, idleTimeoutMillis: 30000, connectionTimeoutMillis: 10000 });
    this.pool.on('error', (e) => console.error('[pg] 유휴 연결 오류:', e.message));
  }
  async init() {
    await this.pool.query(`CREATE TABLE IF NOT EXISTS lumen_ranking (
      player_id  TEXT PRIMARY KEY,
      nickname   TEXT NOT NULL,
      time_ms    INTEGER NOT NULL,
      marks      INTEGER NOT NULL DEFAULT 0,
      dist       INTEGER NOT NULL DEFAULT 0,
      no_map     BOOLEAN NOT NULL DEFAULT FALSE,
      clears     INTEGER NOT NULL DEFAULT 1,
      last_run   TEXT NOT NULL DEFAULT '',
      updated_at BIGINT NOT NULL DEFAULT 0
    )`);
  }
  async load() {
    const r = await this.pool.query('SELECT player_id, nickname, time_ms, marks, dist, no_map, clears, last_run, updated_at FROM lumen_ranking');
    return r.rows.map((x) => ({ playerId: x.player_id, nickname: x.nickname, timeMs: x.time_ms, marks: x.marks, dist: x.dist, noMap: x.no_map, clears: x.clears, lastRun: x.last_run, at: Number(x.updated_at) }));
  }
  async save(e) {
    await this.pool.query(
      `INSERT INTO lumen_ranking (player_id, nickname, time_ms, marks, dist, no_map, clears, last_run, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
       ON CONFLICT (player_id) DO UPDATE SET nickname = EXCLUDED.nickname, time_ms = EXCLUDED.time_ms, marks = EXCLUDED.marks,
         dist = EXCLUDED.dist, no_map = EXCLUDED.no_map, clears = EXCLUDED.clears, last_run = EXCLUDED.last_run, updated_at = EXCLUDED.updated_at`,
      [e.playerId, e.nickname, e.timeMs, e.marks, e.dist, e.noMap, e.clears, e.lastRun, e.at]);
  }
  async remove(playerId) { await this.pool.query('DELETE FROM lumen_ranking WHERE player_id = $1', [playerId]); }
  async close() { await this.pool.end(); }
}

/* ───────── 랭킹 (메모리에 올려 두고, 바뀔 때마다 저장소에 반영) ───────── */
const entries = new Map(); // playerId → { playerId, nickname, timeMs, marks, dist, noMap, clears, lastRun, at }
const store = DATABASE_URL ? new PgStore(DATABASE_URL) : new FileStore(DATA_FILE);
if (store instanceof FileStore) store.snapshot = () => [...entries.values()];
let ready = false, boardCache = null;

function board() { // 총 시간 오름차순, 같으면 먼저 세운 기록이 위
  if (!boardCache) boardCache = [...entries.values()].sort((a, b) => a.timeMs - b.timeMs || a.at - b.at);
  return boardCache;
}
const publicRow = (e, rank, me) => ({ rank, nickname: e.nickname, timeMs: e.timeMs, marks: e.marks, dist: e.dist, noMap: e.noMap, clears: e.clears, at: e.at, me });

function cleanNick(v) {
  const s = String(v == null ? '' : v).normalize('NFC').replace(/[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/gu, '').replace(/\s+/g, ' ').trim();
  const out = [...s].slice(0, 12).join('').trim();
  return [...out].length >= 2 ? out : '';
}
const isId = (v) => typeof v === 'string' && /^[A-Za-z0-9-]{8,64}$/.test(v);
const isInt = (v, lo, hi) => Number.isInteger(v) && v >= lo && v <= hi;

async function submit(body) {
  const nickname = cleanNick(body.nickname);
  if (!isId(body.playerId) || !isId(body.runId)) return [400, { error: '잘못된 요청입니다.' }];
  if (!nickname) return [400, { error: '닉네임은 2~12자여야 합니다.' }];
  if (body.floors !== FLOORS) return [400, { error: '옥상까지 모두 깨야 랭킹에 등재됩니다.' }];
  if (!isInt(body.timeMs, MIN_TIME_MS, MAX_TIME_MS) || !isInt(body.marks, 0, 1e6) || !isInt(body.dist, 0, 1e7)) return [400, { error: '기록 값이 올바르지 않습니다.' }];
  const prev = entries.get(body.playerId);
  if (!prev && entries.size >= MAX_PLAYERS) return [503, { error: '랭킹이 가득 찼습니다.' }];
  let improved = false;
  if (!prev || prev.lastRun !== body.runId) { // 같은 판을 다시 보내면(재전송) 아무것도 바뀌지 않는다
    improved = !prev || body.timeMs < prev.timeMs;
    const next = improved
      ? { playerId: body.playerId, nickname, timeMs: body.timeMs, marks: body.marks, dist: body.dist, noMap: body.noMap === true, clears: (prev ? prev.clears : 0) + 1, lastRun: body.runId, at: Date.now() }
      : { ...prev, nickname, clears: prev.clears + 1, lastRun: body.runId };
    await store.save(next); // 저장에 실패하면 예외 → 메모리는 그대로
    entries.set(next.playerId, next);
    boardCache = null;
  }
  const b = board(), me = entries.get(body.playerId);
  return [200, { ok: true, improved, rank: b.indexOf(me) + 1, total: b.length, bestMs: me.timeMs }];
}

function ranking(playerId) {
  const b = board(), me = isId(playerId) ? entries.get(playerId) : null;
  return {
    total: b.length, durable: store.durable,
    top: b.slice(0, TOP_LIMIT).map((e, i) => publicRow(e, i + 1, e === me)),
    me: me ? publicRow(me, b.indexOf(me) + 1, true) : null,
  };
}

/* ───────── HTTP ───────── */
const hits = new Map(); // 간단한 IP별 요청 제한
function limited(req, bucket, max) {
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  const key = bucket + ip, now = Date.now(), h = hits.get(key);
  if (!h || now > h.reset) { hits.set(key, { n: 1, reset: now + 60000 }); return false; }
  return ++h.n > max;
}
setInterval(() => { const now = Date.now(); for (const [k, h] of hits) if (now > h.reset) hits.delete(k); }, 60000).unref();

const SECURITY = {
  'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'no-referrer',
  'Content-Security-Policy': "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'self'",
};
function json(res, code, obj) {
  res.writeHead(code, { ...SECURITY, 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}
function readJson(req) {
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on('data', (c) => { size += c.length; if (size > 4096) { reject(new Error('too large')); req.destroy(); } else chunks.push(c); });
    req.on('end', () => { try { const o = JSON.parse(Buffer.concat(chunks).toString('utf8')); resolve(o && typeof o === 'object' ? o : {}); } catch (e) { reject(e); } });
    req.on('error', reject);
  });
}
function isAdmin(req) {
  const t = String(req.headers['x-admin-token'] || '');
  if (!ADMIN_TOKEN || t.length !== ADMIN_TOKEN.length) return false;
  return crypto.timingSafeEqual(Buffer.from(t), Buffer.from(ADMIN_TOKEN));
}

const pageCache = new Map(); // 파일이 바뀌면(mtime) 다시 읽는다
async function sendPage(req, res, name) {
  const file = path.join(__dirname, name), st = await fs.promises.stat(file);
  let c = pageCache.get(name);
  if (!c || c.mtime !== st.mtimeMs) {
    const raw = await fs.promises.readFile(file);
    c = { mtime: st.mtimeMs, raw, gz: zlib.gzipSync(raw) };
    pageCache.set(name, c);
  }
  const gz = /\bgzip\b/.test(String(req.headers['accept-encoding'] || ''));
  const head = { ...SECURITY, 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', Vary: 'Accept-Encoding' };
  if (gz) head['Content-Encoding'] = 'gzip';
  res.writeHead(200, head);
  res.end(req.method === 'HEAD' ? undefined : gz ? c.gz : c.raw);
}

async function handle(req, res) {
  const url = new URL(req.url, 'http://x'), p = url.pathname, m = req.method;
  if (p === '/healthz') return json(res, 200, { ok: true, ready });
  if ((m === 'GET' || m === 'HEAD') && PAGES[p]) return sendPage(req, res, PAGES[p]);
  if (!p.startsWith('/api/')) return json(res, 404, { error: 'not found' });
  if (!ready) return json(res, 503, { error: '랭킹 서버가 준비 중입니다. 잠시 후 다시 시도하세요.' });

  if (p === '/api/ranking' && m === 'GET') {
    if (limited(req, 'g', 120)) return json(res, 429, { error: '요청이 너무 많습니다.' });
    return json(res, 200, ranking(url.searchParams.get('player')));
  }
  if (p === '/api/ranking' && m === 'POST') {
    if (limited(req, 'p', 10)) return json(res, 429, { error: '요청이 너무 많습니다.' });
    let body;
    try { body = await readJson(req); } catch (_) { return json(res, 400, { error: '잘못된 요청입니다.' }); }
    const [code, out] = await submit(body);
    return json(res, code, out);
  }
  if (p.startsWith('/api/admin/')) { // 관리: ADMIN_TOKEN 환경변수가 있을 때만 열린다
    if (limited(req, 'a', 60)) return json(res, 429, { error: '요청이 너무 많습니다.' });
    if (!isAdmin(req)) return json(res, ADMIN_TOKEN ? 401 : 404, { error: ADMIN_TOKEN ? '관리자 토큰이 올바르지 않습니다.' : 'not found' });
    if (p === '/api/admin/ranking' && m === 'GET') return json(res, 200, { durable: store.durable, rows: board().map((e, i) => ({ ...publicRow(e, i + 1, false), playerId: e.playerId })) });
    const del = /^\/api\/admin\/ranking\/([A-Za-z0-9-]{8,64})$/.exec(p);
    if (del && m === 'DELETE') {
      if (!entries.has(del[1])) return json(res, 404, { error: '없는 기록입니다.' });
      await store.remove(del[1]); // 실패하면 예외 → 메모리는 그대로 (파일 저장소는 잠시 뒤 스냅샷을 쓴다)
      entries.delete(del[1]); boardCache = null;
      return json(res, 200, { ok: true });
    }
  }
  return json(res, 404, { error: 'not found' });
}

const server = http.createServer((req, res) => {
  handle(req, res).catch((e) => {
    console.error('[http]', req.method, req.url, e.message);
    if (!res.headersSent) json(res, 500, { error: '서버 오류가 발생했습니다.' }); else res.end();
  });
});

async function boot() { // DB 가 아직 안 떴으면 게임은 그대로 서비스하면서 계속 재시도
  try {
    await store.init();
    for (const e of await store.load()) if (e && isId(e.playerId)) entries.set(e.playerId, e);
    boardCache = null; ready = true;
    console.log(`[ranking] ${entries.size}명 불러옴 · 저장소: ${store.durable ? 'Postgres' : '파일(' + DATA_FILE + ') — 재시작하면 사라질 수 있음'}`);
  } catch (e) {
    console.error('[ranking] 저장소 연결 실패, 15초 뒤 재시도:', e.message);
    setTimeout(boot, 15000).unref();
  }
}

server.listen(PORT, '0.0.0.0', () => { console.log(`[lumen] http://localhost:${PORT}  (관리: ${ADMIN_TOKEN ? '/admin' : 'ADMIN_TOKEN 미설정 — 꺼짐'})`); boot(); });
for (const sig of ['SIGTERM', 'SIGINT']) process.on(sig, () => { server.close(); store.close().catch(() => {}).finally(() => process.exit(0)); });
