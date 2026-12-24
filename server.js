'use strict';
/* ============================================================================
   RetroBlox · servidor único (Render + Neon)
   - Sirve el juego (carpeta /public)
   - API de cuentas, tienda y perfil  (POST /api/...)
   - Tiempo real por WebSocket (/ws): presencia + mensajes, igual que hacía Supabase Realtime
   - Rondas de Combate FFA en memoria (no gastan base de datos)
   ============================================================================ */
const fs = require('fs');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const zlib = require('zlib');
const express = require('express');
const compression = require('compression');
const { WebSocketServer } = require('ws');
const { Pool } = require('pg');
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const CATALOG = require('./catalog.json'); // id -> precio (tienda, armas, radio)

const PORT = Number(process.env.PORT) || 3000;
const JWT_SECRET = process.env.JWT_SECRET;
const ALLOWED_ORIGIN = process.env.ALLOWED_ORIGIN || '*'; // pon aquí la URL de tu juego si lo alojas en otro sitio
if (!JWT_SECRET || JWT_SECRET.length < 16) { console.error('Falta la variable JWT_SECRET (mínimo 16 caracteres)'); process.exit(1); }
if (!process.env.DATABASE_URL) { console.error('Falta la variable DATABASE_URL (la cadena de conexión de Neon)'); process.exit(1); }

/* ------------------------------ base de datos ------------------------------ */
function cleanUrl(u) { try { const x = new URL(u); x.searchParams.delete('channel_binding'); return x.toString(); } catch (e) { return u; } }
const pool = new Pool({
  connectionString: cleanUrl(process.env.DATABASE_URL),
  max: 5,
  idleTimeoutMillis: 10000,       // cierra conexiones ociosas: así Neon puede dormirse
  connectionTimeoutMillis: 20000
});
pool.on('error', e => console.error('[pg]', e.message));
const sleep = ms => new Promise(r => setTimeout(r, ms));
let schemaReady = null;
function ensureSchema() {
  if (!schemaReady) {
    const sql = fs.readFileSync(path.join(__dirname, 'schema.sql'), 'utf8');
    schemaReady = pool.query(sql).catch(e => { schemaReady = null; throw e; });
  }
  return schemaReady;
}
async function q(text, params) {
  for (let i = 0; ; i++) {
    try { await ensureSchema(); return await pool.query(text, params); }
    catch (e) {
      const isSql = /^[0-9A-Z]{5}$/.test(e.code || '');      // errores SQL reales: no se reintentan
      if (isSql || i >= 2) throw e;
      await sleep(600 * (i + 1));                              // Neon despertando o conexión cortada
    }
  }
}

/* --------------------------------- utilidades -------------------------------- */
class HttpError extends Error { constructor(message, status = 400, code) { super(message); this.status = status; this.code = code; } }
const isObj = v => v && typeof v === 'object' && !Array.isArray(v);
const USER_RE = /^[A-Za-z0-9_]{3,16}$/;
const DISPLAY_RE = /^[\p{L}\p{N}_][\p{L}\p{N}_ ]{1,14}[\p{L}\p{N}_]$/u;
const SLOTS = ['shirt', 'pants', 'accessory', 'face', 'hair', 'emote'];
const pvOf = hash => crypto.createHash('sha256').update(hash).digest('hex').slice(0, 10);
const signToken = u => jwt.sign({ sub: u.id, un: u.username, pv: pvOf(u.pass_hash) }, JWT_SECRET, { expiresIn: '45d' });
const sessionOf = u => ({ token: signToken(u), user: { id: u.id, username: u.username, email: u.username.toLowerCase() + '@retroblox.game' } });
function verifyToken(t) { try { return jwt.verify(t, JWT_SECRET); } catch (e) { return null; } }

/* límite de intentos (en memoria) */
const hits = new Map();
function limit(key, max, windowMs) {
  const now = Date.now(); let h = hits.get(key);
  if (!h || now > h.reset) { h = { n: 0, reset: now + windowMs }; hits.set(key, h); }
  if (++h.n > max) throw new HttpError('Demasiados intentos seguidos, espera un momento', 429, 'rate_limit');
}
setInterval(() => { const now = Date.now(); for (const [k, h] of hits) if (now > h.reset) hits.delete(k); }, 60000).unref();

/* comprobación de contraseña cambiada (revoca sesiones antiguas) con caché de 60 s */
const pvCache = new Map();
async function checkPv(uid, pv) {
  const c = pvCache.get(uid);
  if (c && Date.now() - c.at < 60000) { if (c.pv !== pv) throw new HttpError('Sesión caducada: vuelve a iniciar sesión', 401); return; }
  const r = await q('select pass_hash from rb_users where id=$1', [uid]);
  if (!r.rows.length) throw new HttpError('Sesión caducada: vuelve a iniciar sesión', 401);
  const cur = pvOf(r.rows[0].pass_hash);
  pvCache.set(uid, { pv: cur, at: Date.now() });
  if (cur !== pv) throw new HttpError('Sesión caducada: vuelve a iniciar sesión', 401);
}

/* perfil público (nombre, ropa) con caché; se invalida al guardar */
const pubCache = new Map();
async function publicProfile(id) {
  const c = pubCache.get(id);
  if (c && Date.now() - c.at < 10 * 60000) return c.data;
  const r = await q('select coalesce(display_name,username) as display_name, look, equipped from rb_users where id=$1', [id]);
  const data = r.rows[0] || null;
  if (data) { pubCache.set(id, { data, at: Date.now() }); if (pubCache.size > 2000) pubCache.delete(pubCache.keys().next().value); }
  return data;
}
const ext = r => ({ display_name: r.display_name || r.username, bio: r.bio || '', next_change_at: r.name_changed_at ? new Date(new Date(r.name_changed_at).getTime() + 5 * 86400000).toISOString() : null });

/* ------------------------- Combate FFA: rondas en memoria ------------------------- */
const CF_COUNTDOWN_MS = 12000, CF_DURATION_MS = 5 * 60000, CF_GRACE_MS = 20000, CF_MAPS = 5, CF_WIN_KEYS = 20;
const CF = { round: null, finished: new Map() };
function cfRoster() { const ch = channels.get('rb-cffa'); return ch ? ch.presenceCount() : 0; }
function cfPrune(now) {
  for (const [id, r] of CF.finished) if (now > r.end + 10 * 60000) CF.finished.delete(id);
}
function cfSync() {
  const now = Date.now(); cfPrune(now);
  if (CF.round && now >= CF.round.end + CF_GRACE_MS) CF.round = null;
  if (!CF.round && cfRoster() >= 2) {
    const start = now + CF_COUNTDOWN_MS;
    CF.round = { id: start, start, end: start + CF_DURATION_MS, map: 1 + Math.floor(Math.random() * CF_MAPS), reports: new Map(), claimed: new Set() };
    CF.finished.set(CF.round.id, CF.round);
  }
  const r = CF.round;
  return r ? { round_id: r.id, start_ms: r.start, end_ms: r.end, map: r.map, now_ms: now } : { round_id: null, now_ms: now };
}
const cfRound = id => CF.finished.get(Number(id)) || null;

/* ------------------------------ funciones del juego ------------------------------ */
/* cada función recibe (ctx, args); ctx = { uid, pv } ; devuelven el "data" de la respuesta */
const RPC = {
  /* públicas */
  async rb_username_free(c, { p_name }) {
    const n = String(p_name || '').trim().toLowerCase();
    if (!USER_RE.test(n)) return false;
    const r = await q('select 1 from rb_users where username_lc=$1 or display_lc=$1', [n]);
    return r.rows.length === 0;
  },

  /* perfil */
  async rb_me(c) {
    await checkPv(c.uid, c.pv);
    const r = await q('select id, username, wallet, owned, equipped, look, coalesce(display_name,username) as display_name from rb_users where id=$1', [c.uid]);
    if (!r.rows.length) throw new HttpError('Perfil no encontrado', 404);
    return r.rows[0];
  },
  async rb_save(c, { p_look, p_equipped }) {
    await checkPv(c.uid, c.pv);
    const look = isObj(p_look) ? p_look : {};
    if (JSON.stringify(look).length > 6000) throw new HttpError('Datos demasiado grandes');
    const cur = await q('select owned from rb_users where id=$1', [c.uid]);
    if (!cur.rows.length) throw new HttpError('Perfil no encontrado', 404);
    const owned = new Set(cur.rows[0].owned);
    const eq = {};
    for (const s of SLOTS) {
      const v = isObj(p_equipped) ? p_equipped[s] : null;
      eq[s] = (typeof v === 'string' && CATALOG[v] !== undefined && (CATALOG[v] === 0 || owned.has(v))) ? v : null;   // solo ropa que es tuya (o gratis)
    }
    await q('update rb_users set look=$2::jsonb, equipped=$3::jsonb where id=$1', [c.uid, JSON.stringify(look), JSON.stringify(eq)]);
    pubCache.delete(c.uid);
    return true;
  },
  async rb_my_ext(c) {
    await checkPv(c.uid, c.pv);
    const r = await q('select username, display_name, bio, name_changed_at from rb_users where id=$1', [c.uid]);
    if (!r.rows.length) throw new HttpError('Perfil no encontrado', 404);
    return ext(r.rows[0]);
  },
  async rb_set_display_name(c, { p_name }) {
    await checkPv(c.uid, c.pv);
    const name = String(p_name || '').trim().replace(/\s+/g, ' ');
    if (!DISPLAY_RE.test(name)) throw new HttpError('El nombre debe tener de 3 a 16 caracteres: letras, números, espacios o _');
    const r = await q('select username, display_name, bio, name_changed_at from rb_users where id=$1', [c.uid]);
    if (!r.rows.length) throw new HttpError('Perfil no encontrado', 404);
    const u = r.rows[0];
    if ((u.display_name || u.username) === name) return ext(u);
    if (u.name_changed_at && Date.now() < new Date(u.name_changed_at).getTime() + 5 * 86400000) throw new HttpError('Solo puedes cambiar el nombre una vez cada 5 días');
    const lc = name.toLowerCase();
    const dup = await q('select 1 from rb_users where id<>$1 and (username_lc=$2 or display_lc=$2 or (display_lc is null and username_lc=$2))', [c.uid, lc]);
    if (dup.rows.length) throw new HttpError('Ese nombre ya está en uso');
    try {
      const up = await q('update rb_users set display_name=$2, display_lc=$3, name_changed_at=now() where id=$1 returning username, display_name, bio, name_changed_at', [c.uid, name, lc]);
      pubCache.delete(c.uid);
      return ext(up.rows[0]);
    } catch (e) { if (e.code === '23505') throw new HttpError('Ese nombre ya está en uso'); throw e; }
  },
  async rb_set_bio(c, { p_bio }) {
    await checkPv(c.uid, c.pv);
    await q('update rb_users set bio=$2 where id=$1', [c.uid, String(p_bio || '').slice(0, 160)]);
    return true;
  },
  async rb_get_game_settings(c, { p_game }) {
    const g = String(p_game || '');
    if (!/^[a-z]{2,12}$/.test(g)) return {};
    const r = await q('select settings -> $2 as s from rb_users where id=$1', [c.uid, g]);
    return (r.rows[0] && r.rows[0].s) || {};
  },
  async rb_set_game_settings(c, { p_game, p_settings }) {
    const g = String(p_game || '');
    if (!/^[a-z]{2,12}$/.test(g) || !isObj(p_settings)) throw new HttpError('Ajustes no válidos');
    const json = JSON.stringify(p_settings);
    if (json.length > 3000) throw new HttpError('Ajustes demasiado grandes');
    await q('update rb_users set settings = jsonb_set(settings, array[$2]::text[], $3::jsonb, true) where id=$1', [c.uid, g, json]);
    return true;
  },

  /* tienda y recompensas: las valida el servidor */
  async rb_buy(c, { p_item }) {
    await checkPv(c.uid, c.pv);
    const id = String(p_item || '');
    const price = CATALOG[id];
    if (price === undefined) throw new HttpError('Artículo desconocido');
    const r = await q('update rb_users set wallet=wallet-$2, owned=array_append(owned,$3) where id=$1 and not ($3 = any(owned)) and wallet>=$2 returning wallet, owned', [c.uid, price, id]);
    if (r.rows.length) return r.rows[0];
    const cur = await q('select wallet, owned from rb_users where id=$1', [c.uid]);
    if (cur.rows[0] && cur.rows[0].owned.includes(id)) throw new HttpError('Ya tienes este artículo');
    throw new HttpError('No tienes suficientes llaves');
  },
  async rb_reward(c, { p_kind }) {
    await checkPv(c.uid, c.pv);
    if (p_kind === 'hotel') {                 // Hotel Ofuda: +10, como mucho una vez cada 90 s
      const h = await q("update rb_users set wallet=wallet+10, last_hotel_at=now() where id=$1 and (last_hotel_at is null or last_hotel_at < now() - interval '90 seconds') returning wallet", [c.uid]);
      if (h.rows.length) return { wallet: h.rows[0].wallet, gained: 10 };
      const w = await q('select wallet from rb_users where id=$1', [c.uid]);
      return { wallet: w.rows[0] ? w.rows[0].wallet : 0, gained: 0 };
    }
    if (p_kind !== 'obby') throw new HttpError('Recompensa desconocida');
    const r = await q("update rb_users set wallet=wallet+3, last_reward_at=now() where id=$1 and (last_reward_at is null or last_reward_at < now() - interval '60 seconds') returning wallet", [c.uid]);
    if (r.rows.length) return { wallet: r.rows[0].wallet, gained: 3 };
    const cur = await q('select wallet from rb_users where id=$1', [c.uid]);
    return { wallet: cur.rows[0] ? cur.rows[0].wallet : 0, gained: 0 };
  },

  /* Combate FFA (en memoria; solo toca la base de datos al cobrar el premio) */
  async rb_cffa_sync() { return cfSync(); },
  async rb_cffa_taunt() { return 1 + Math.floor(Math.random() * 7); },
  async rb_cffa_end(c, { p_round }) {
    const r = cfRound(p_round);
    if (r && Date.now() < r.end) r.end = Date.now();
    return true;
  },
  async rb_cffa_report(c, { p_round, p_kills }) {
    const r = cfRound(p_round);
    if (!r) throw new HttpError('Ronda no encontrada');
    if (Date.now() < r.start) throw new HttpError('La ronda aún no ha empezado');
    const kills = Math.max(0, Math.min(100, Math.floor(Number(p_kills) || 0)));
    r.reports.set(c.uid, Math.max(kills, r.reports.get(c.uid) || 0));
    return true;
  },
  async rb_cffa_claim(c, { p_round }) {
    const r = cfRound(p_round);
    if (!r) throw new HttpError('Ronda no encontrada');
    const now = Date.now();
    if (now < r.end + 3000) return { wait: true, gained: 0 };        // esperamos a que todos informen sus kills
    if (!r.reports.has(c.uid)) throw new HttpError('No has informado de tus kills en esta ronda');
    if (r.claimed.has(c.uid)) return { gained: 0 };
    r.claimed.add(c.uid);
    let top = 0; for (const k of r.reports.values()) if (k > top) top = k;
    const mine = r.reports.get(c.uid);
    if (top > 0 && mine >= top) {
      await checkPv(c.uid, c.pv);
      const up = await q('update rb_users set wallet=wallet+$2 where id=$1 returning wallet', [c.uid, CF_WIN_KEYS]);
      return { gained: CF_WIN_KEYS, wallet: up.rows[0] ? up.rows[0].wallet : 0 };
    }
    return { gained: 0 };
  }
};
const PUBLIC_RPC = new Set(['rb_username_free']);
const DUMMY_HASH = bcrypt.hashSync('retroblox-dummy', 10);   // para que el login tarde igual exista o no el usuario

/* ----------------------------------- HTTP ----------------------------------- */
const app = express();
app.set('trust proxy', 1);
app.disable('x-powered-by');
app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', ALLOWED_ORIGIN);
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Max-Age', '86400');
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});
/* el juego (index.html) se comprime una sola vez y se sirve desde memoria; el navegador lo revalida con ETag (304) */
let indexCache = null;
function loadIndex() {
  const file = path.join(__dirname, 'public', 'index.html');
  const st = fs.statSync(file);
  if (indexCache && indexCache.mtime === st.mtimeMs) return indexCache;
  const raw = fs.readFileSync(file);
  indexCache = { mtime: st.mtimeMs, raw, gz: zlib.gzipSync(raw, { level: 9 }), etag: '"' + crypto.createHash('sha1').update(raw).digest('hex').slice(0, 20) + '"' };
  return indexCache;
}
app.get(['/', '/index.html'], (req, res) => {
  let c; try { c = loadIndex(); } catch (e) { return res.status(500).type('text').send('Falta public/index.html'); }
  res.setHeader('ETag', c.etag); res.setHeader('Cache-Control', 'no-cache'); res.setHeader('Vary', 'Accept-Encoding'); res.type('html');
  if (req.headers['if-none-match'] === c.etag) return res.sendStatus(304);
  if (/\bgzip\b/.test(req.headers['accept-encoding'] || '')) { res.setHeader('Content-Encoding', 'gzip'); return res.send(c.gz); }
  res.send(c.raw);
});
app.use(compression());
app.use(express.json({ limit: '20kb' }));
app.get('/health', (req, res) => res.type('text').send('ok'));

const wrap = fn => (req, res) => Promise.resolve(fn(req, res)).catch(e => {
  if (e instanceof HttpError) return res.status(e.status).json({ error: { message: e.message, code: e.code || String(e.status) } });
  console.error('[error]', req.method, req.path, e);
  res.status(500).json({ error: { message: 'Error del servidor, inténtalo de nuevo', code: '500' } });
});
function auth(req) {
  const m = /^Bearer (.+)$/.exec(req.headers.authorization || '');
  const t = m && verifyToken(m[1]);
  if (!t) throw new HttpError('Sesión caducada: vuelve a iniciar sesión', 401);
  return { uid: t.sub, pv: t.pv, un: t.un };
}

app.post('/api/register', wrap(async (req, res) => {
  limit('reg:' + req.ip, 8, 3600000);
  const username = String((req.body || {}).username || '').trim(), password = String((req.body || {}).password || '');
  if (!USER_RE.test(username)) throw new HttpError('Usuario: 3 a 16 letras, números o _');
  if (password.length < 6) throw new HttpError('Password should be at least 6 characters');
  if (password.length > 72) throw new HttpError('La contraseña es demasiado larga');
  const lc = username.toLowerCase();
  const dup = await q('select 1 from rb_users where username_lc=$1 or display_lc=$1', [lc]);
  if (dup.rows.length) throw new HttpError('User already registered', 409);
  const hash = await bcrypt.hash(password, 10);
  try {
    const r = await q('insert into rb_users (username, username_lc, pass_hash) values ($1,$2,$3) returning id, username, pass_hash', [username, lc, hash]);
    res.json(sessionOf(r.rows[0]));
  } catch (e) { if (e.code === '23505') throw new HttpError('User already registered', 409); throw e; }
}));

app.post('/api/login', wrap(async (req, res) => {
  const username = String((req.body || {}).username || '').trim().toLowerCase(), password = String((req.body || {}).password || '');
  limit('login:' + req.ip, 20, 600000); limit('loginu:' + username, 10, 600000);
  const r = USER_RE.test(username) ? await q('select id, username, pass_hash from rb_users where username_lc=$1', [username]) : { rows: [] };
  const u = r.rows[0];
  const ok = await bcrypt.compare(password.slice(0, 72), u ? u.pass_hash : DUMMY_HASH) && Boolean(u);
  if (!ok) throw new HttpError('Invalid login credentials', 400);
  res.json(sessionOf(u));
}));

app.post('/api/password', wrap(async (req, res) => {
  const c = auth(req);
  const cur = String((req.body || {}).current || ''), next = String((req.body || {}).password || '');
  limit('pw:' + c.uid, 10, 600000);
  if (next.length < 6) throw new HttpError('Password should be at least 6 characters');
  if (next.length > 72) throw new HttpError('La contraseña es demasiado larga');
  const r = await q('select id, username, pass_hash from rb_users where id=$1', [c.uid]);
  const u = r.rows[0];
  if (!u || !(await bcrypt.compare(cur.slice(0, 72), u.pass_hash))) throw new HttpError('La contraseña actual no coincide', 400);
  const hash = await bcrypt.hash(next, 10);
  await q('update rb_users set pass_hash=$2 where id=$1', [c.uid, hash]);
  pvCache.delete(c.uid);
  res.json(sessionOf({ id: u.id, username: u.username, pass_hash: hash }));
}));

app.post('/api/rpc/:name', wrap(async (req, res) => {
  const fn = RPC[req.params.name];
  if (!fn) throw new HttpError('Función desconocida', 404);
  let ctx = { uid: null, pv: null };
  if (!PUBLIC_RPC.has(req.params.name)) ctx = auth(req);
  else limit('free:' + req.ip, 60, 60000);
  const data = await fn(ctx, isObj(req.body) ? req.body : {});
  res.json({ data: data === undefined ? null : data });
}));

app.get('/api/public/:id', wrap(async (req, res) => {
  auth(req);
  if (!/^[0-9a-f-]{36}$/i.test(req.params.id)) throw new HttpError('Id no válido');
  res.json({ data: await publicProfile(req.params.id) });
}));

app.use(express.static(path.join(__dirname, 'public'), { maxAge: 0, etag: true, index: false }));

/* --------------------------- tiempo real (WebSocket) --------------------------- */
const channels = new Map();
class Channel {
  constructor(name) { this.name = name; this.members = new Set(); this.dirty = false; this.timer = null; }
  presenceState() {
    const st = {};
    for (const ws of this.members) { const m = ws.meta.get(this.name); if (m !== undefined) (st[ws.uid] || (st[ws.uid] = [])).push(m); }
    return st;
  }
  presenceCount() { const s = new Set(); for (const ws of this.members) if (ws.meta.has(this.name)) s.add(ws.uid); return s.size; }
  markDirty() {
    if (this.dirty) return; this.dirty = true;
    this.timer = setTimeout(() => { this.dirty = false; this.pushPresence(); }, 80);
  }
  pushPresence(only) {
    const out = JSON.stringify({ t: 'pres', ch: this.name, state: this.presenceState() });
    for (const ws of (only ? [only] : this.members)) if (ws.readyState === 1) ws.send(out);
  }
}
const MAX_WS = 400;
const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 });
server.on('upgrade', (req, socket, head) => {
  if (!req.url.startsWith('/ws')) return socket.destroy();
  const origin = req.headers.origin;
  if (ALLOWED_ORIGIN !== '*' && origin && origin !== ALLOWED_ORIGIN) return socket.destroy();
  if (wss.clients.size >= MAX_WS) return socket.destroy();
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, req));
});
const CH_RE = /^rb-[a-z0-9_-]{1,40}$/i;
function leaveChannel(ws, name) {
  const ch = channels.get(name); if (!ch) return;
  ch.members.delete(ws); const had = ws.meta.delete(name); ws.chs.delete(name);
  if (!ch.members.size) { clearTimeout(ch.timer); channels.delete(name); } else if (had) ch.markDirty();
}
wss.on('connection', ws => {
  ws.uid = null; ws.chs = new Set(); ws.meta = new Map(); ws.alive = true; ws.tokens = 300; ws.lastRefill = Date.now();
  const authTimer = setTimeout(() => { if (!ws.uid) ws.terminate(); }, 10000);
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    ws.alive = true;
    const now = Date.now();                                  // freno de mensajes por conexión (~200/s)
    ws.tokens = Math.min(400, ws.tokens + (now - ws.lastRefill) * 0.2); ws.lastRefill = now;
    if (ws.tokens < 1) return; ws.tokens--;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    if (m.t === 'ping') return ws.send('{"t":"pong"}');
    if (m.t === 'auth') {
      const tk = verifyToken(String(m.token || ''));
      if (!tk) { ws.send('{"t":"auth","ok":false}'); return ws.close(4001, 'auth'); }
      ws.uid = tk.sub; clearTimeout(authTimer);
      return ws.send(JSON.stringify({ t: 'auth', ok: true, uid: ws.uid }));
    }
    if (!ws.uid) return;
    const name = String(m.ch || '');
    if (!CH_RE.test(name)) return;
    switch (m.t) {
      case 'join': {
        if (!ws.chs.has(name) && ws.chs.size >= 8) return;
        let ch = channels.get(name); if (!ch) channels.set(name, ch = new Channel(name));
        ch.members.add(ws); ws.chs.add(name);
        ws.send(JSON.stringify({ t: 'joined', ch: name }));
        ch.pushPresence(ws);
        break;
      }
      case 'leave': leaveChannel(ws, name); break;
      case 'bc': {
        if (!ws.chs.has(name) || typeof m.ev !== 'string' || m.ev.length > 24) return;
        const ch = channels.get(name); if (!ch) return;
        const out = JSON.stringify({ t: 'bc', ch: name, ev: m.ev, p: m.p });
        for (const o of ch.members) if (o !== ws && o.readyState === 1 && o.bufferedAmount < 1e6) o.send(out);
        break;
      }
      case 'track': {
        if (!ws.chs.has(name) || JSON.stringify(m.m || null).length > 2000) return;
        ws.meta.set(name, m.m === undefined ? {} : m.m);
        const ch = channels.get(name); if (ch) ch.markDirty();
        break;
      }
      case 'untrack': {
        if (ws.meta.delete(name)) { const ch = channels.get(name); if (ch) ch.markDirty(); }
        break;
      }
    }
  });
  ws.on('close', () => { clearTimeout(authTimer); for (const name of [...ws.chs]) leaveChannel(ws, name); });
  ws.on('error', () => {});
});
setInterval(() => {                                         // latido: retira conexiones muertas
  for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; try { ws.ping(); } catch (e) {} }
}, 25000).unref();

/* --------------------------------- arranque --------------------------------- */
server.listen(PORT, () => console.log('RetroBlox escuchando en el puerto ' + PORT));
function shutdown() {
  console.log('Cerrando…');
  for (const ws of wss.clients) try { ws.close(1001, 'restart'); } catch (e) {}
  server.close(() => pool.end().finally(() => process.exit(0)));
  setTimeout(() => process.exit(0), 5000).unref();
}
process.on('SIGTERM', shutdown); process.on('SIGINT', shutdown);
module.exports = { server };
