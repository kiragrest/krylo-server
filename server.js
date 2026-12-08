#!/usr/bin/env node
/* Крыло — сервер мессенджера, версия 0.3
 * Без зависимостей: нужен только Node.js 18 или новее.
 * Запуск:  node server.js        (порт 8787, переменные: PORT, HOST, KRYLO_DATA)
 */
'use strict';

async function main() {
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), os = require('os');

const VERSION = '0.3';
const PORT = +process.env.PORT || 8787;
const HOST = process.env.HOST || '0.0.0.0';
const DATA = process.env.KRYLO_DATA || path.join(__dirname, 'data');
const DBFILE = path.join(DATA, 'db.json');
const FILES = path.join(DATA, 'files');
fs.mkdirSync(FILES, { recursive: true });
const STARTED = Date.now();
const MAX_MSGS = 5000, MAX_TEXT = 4000;
const LIMITS = { img: 8e6, voice: 4e6, avatar: 2e6, video: 30e6, file: 25e6 };

/* ---------------- база ---------------- */
let db = { v: 1, users: {}, names: {}, chats: {}, msgs: {}, files: {}, cfg: {}, next: 1 };
const pool = process.env.DATABASE_URL
  ? new (require('pg').Pool)({
      connectionString: process.env.DATABASE_URL,
      ssl: { rejectUnauthorized: false },
      max: 5,
      connectionTimeoutMillis: 10000
    })
  : null;

async function loadDatabase() {
  if (!pool) {
    try {
      db = { ...db, ...JSON.parse(fs.readFileSync(DBFILE, 'utf8')) };
    } catch (e) {
      if (e.code !== 'ENOENT') throw e;
    }
    return;
  }

  await pool.query(`
    CREATE TABLE IF NOT EXISTS krylo_state (
      id smallint PRIMARY KEY CHECK (id = 1),
      data jsonb NOT NULL,
      updated_at timestamptz NOT NULL DEFAULT now()
    )
  `);

  const result = await pool.query(
    'SELECT data FROM krylo_state WHERE id = 1'
  );

  if (result.rows.length) {
    db = { ...db, ...result.rows[0].data };
    console.log('База загружена из Neon PostgreSQL.');
  } else {
    try {
      db = { ...db, ...JSON.parse(fs.readFileSync(DBFILE, 'utf8')) };
      console.log('Локальная база найдена. Переносим её в Neon.');
    } catch (e) {
      if (e.code !== 'ENOENT') throw e;
      console.log('Neon пуст. Будет создана новая база.');
    }

    await pool.query(
      `INSERT INTO krylo_state (id, data)
       VALUES (1, $1::jsonb)
       ON CONFLICT (id) DO NOTHING`,
      [JSON.stringify(db)]
    );
  }
}

await loadDatabase();
db.cfg = {
  registration: true, maintenance: false, banner: '', botHello: '', botBio: 'Помощник Крыла', rules: [],
  welcome: 'Добро пожаловать в Крыло! Здесь приходят важные новости и ответы поддержки. Напиши мне, если что-то не работает.',
  termsVersion: 1, stun: process.env.KRYLO_STUN ?? 'stun:stun.l.google.com:19302', ...db.cfg
};
let writing = false, dirty = false, timer = 0, writePromise = null;

function save() {
  dirty = true;
  if (!timer) timer = setTimeout(() => { flush(); }, 500);
}

async function flush() {
  timer = 0;

  if (writing) {
    await writePromise;
    if (dirty) return flush();
    return;
  }

  if (!dirty) return;

  writing = true;
  dirty = false;

  writePromise = (async () => {
    const data = JSON.stringify(db);

    if (pool) {
      await pool.query(
        `INSERT INTO krylo_state (id, data, updated_at)
         VALUES (1, $1::jsonb, now())
         ON CONFLICT (id) DO UPDATE
         SET data = EXCLUDED.data, updated_at = now()`,
        [data]
      );
    } else {
      const tmp = DBFILE + '.tmp';
      await fs.promises.writeFile(tmp, data);
      await fs.promises.rename(tmp, DBFILE);
    }
  })();

  try {
    await writePromise;
  } catch (e) {
    dirty = true;
    console.error('Не удалось сохранить базу:', e.message);
  } finally {
    writing = false;
    writePromise = null;
  }

  if (dirty && !timer) {
    timer = setTimeout(() => { flush(); }, 1000);
  }
}

let shuttingDown = false;

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, async () => {
    if (shuttingDown) return;
    shuttingDown = true;

    if (timer) clearTimeout(timer);
    timer = 0;

    try {
      if (writePromise) await writePromise;
      if (dirty) await flush();
      if (writePromise) await writePromise;
    } catch (e) {
      console.error('Ошибка сохранения при остановке:', e.message);
    }

    if (pool) await pool.end();
    process.exit(0);
  });
}

/* ---------------- утилиты ---------------- */
const now = () => Date.now();
const rid = n => crypto.randomBytes(n).toString('hex');
const sha = s => crypto.createHash('sha256').update(s).digest('hex');
const clean = (s, n) => String(s ?? '').replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/g, '').trim().slice(0, n);
const scrypt = (pass, salt) => new Promise((ok, no) => crypto.scrypt(pass, salt, 32, { N: 16384 }, (e, k) => e ? no(e) : ok(k.toString('hex'))));
const eq = (a, b) => { const x = Buffer.from(a), y = Buffer.from(b); return x.length === y.length && crypto.timingSafeEqual(x, y); };
const USERNAME = /^[a-z][a-z0-9_]{2,23}$/;
class Err extends Error { constructor(code, text) { super(text || code); this.code = code; } }
const fail = (code, text) => { throw new Err(code, text); };

/* ---------------- пользователи ---------------- */
const SYSTEM = 'u0';
if (!db.users[SYSTEM]) {
  db.users[SYSTEM] = { id: SYSTEM, username: 'krylo', name: 'Крыло', bio: 'Официальные новости и поддержка', verified: true, system: true, role: 'system', created: now(), sessions: [], contacts: [], prefs: {}, avatar: '' };
  db.names.krylo = SYSTEM; save();
}
const tokens = new Map(); // хеш токена -> {uid, sid}
for (const u of Object.values(db.users)) for (const s of u.sessions || []) tokens.set(s.h, { uid: u.id, sid: s.id });
const conns = new Map();  // uid -> Set<Peer>
const online = uid => (conns.get(uid)?.size || 0) > 0;
const pub = u => u ? ({ id: u.id, username: u.username, name: u.deleted ? 'Удалённый аккаунт' : u.name, bio: u.bio || '', avatar: u.avatar || '', verified: !!u.verified, bot: u.system ? 1 : undefined, online: u.hideSeen ? false : online(u.id), seen: u.hideSeen ? 0 : (u.seen || 0), hidden: u.hideSeen ? 1 : undefined, deleted: u.deleted ? 1 : undefined }) : null;
const mine = u => ({ ...pub(u), online: online(u.id), seen: u.seen || 0, hidden: undefined, hideSeen: u.hideSeen ? 1 : 0, blocked: u.blocked || [], admin: u.role === 'admin' ? 1 : 0, contacts: u.contacts || [], prefs: u.prefs || {}, verifyReq: u.verifyReq || null, created: u.created });

async function createUser(username, name, password, role) {
  const id = 'u' + (db.next++);
  const salt = rid(12);
  const u = { id, username, name, bio: '', avatar: '', verified: role === 'admin', role: role || 'user', salt, hash: await scrypt(password, salt), created: now(), seen: now(), sessions: [], contacts: [], prefs: {}, terms: db.cfg.termsVersion };
  db.users[id] = u; db.names[username] = id; save();
  return u;
}
function newSession(u, device, ip) {
  const token = rid(24), s = { id: rid(5), h: sha(token), device: clean(device, 60) || 'Устройство', created: now(), last: now(), ip };
  u.sessions.push(s);
  while (u.sessions.length > 12) { const old = u.sessions.shift(); tokens.delete(old.h); }
  tokens.set(s.h, { uid: u.id, sid: s.id }); save();
  return token;
}
function dropSession(u, sid) {
  const i = u.sessions.findIndex(s => s.id === sid); if (i < 0) return;
  tokens.delete(u.sessions[i].h); u.sessions.splice(i, 1);
  for (const p of [...(conns.get(u.id) || [])]) if (p.sid === sid) { p.push({ ev: 'logout' }); p.close(); }
  save();
}
function dropAllSessions(u, keepSid) { for (const s of [...u.sessions]) if (s.id !== keepSid) dropSession(u, s.id); }
const authToken = t => { const e = t && tokens.get(sha(String(t))); const u = e && db.users[e.uid]; return u && !u.banned && !u.deleted ? { u, sid: e.sid } : null; };

/* ---------------- чаты ---------------- */
const userChats = new Map(); // uid -> Set<cid>
const link = (uid, cid) => { if (!userChats.has(uid)) userChats.set(uid, new Set()); userChats.get(uid).add(cid); };
for (const c of Object.values(db.chats)) for (const m of c.members) link(m, c.id);
const msgsOf = cid => db.msgs[cid] || (db.msgs[cid] = []);
const privId = (a, b) => 'p_' + [a, b].sort().join('_');
const isAdminOf = (c, uid) => c.owner === uid || (c.admins || []).includes(uid);
function getSaved(uid) {
  const id = 's_' + uid;
  if (!db.chats[id]) { db.chats[id] = { id, type: 'saved', members: [uid], seq: 0, read: {}, created: now(), ro: 0 }; link(uid, id); save(); }
  return db.chats[id];
}
function getPrivate(a, b) {
  const id = privId(a, b);
  if (!db.chats[id]) { db.chats[id] = { id, type: 'private', members: [a, b], seq: 0, read: {}, created: now(), ro: b === SYSTEM || a === SYSTEM ? 1 : 0 }; link(a, id); link(b, id); save(); }
  return db.chats[id];
}
function visibleMsgs(c, uid) { const clr = db.users[uid]?.prefs?.[c.id]?.clear || 0, a = msgsOf(c.id); if (!clr) return a; let i = a.length; while (i > 0 && a[i - 1].id > clr) i--; return a.slice(i); }
function chatView(c, uid) {
  const u = db.users[uid], pref = u.prefs?.[c.id] || {}, vis = visibleMsgs(c, uid), read = c.read[uid] || 0;
  let unread = 0; for (let i = vis.length - 1; i >= 0 && vis[i].id > read; i--) if (vis[i].from !== uid && !vis[i].sys) unread++;
  return { id: c.id, type: c.type, title: c.title || '', about: c.about || '', avatar: c.avatar || '', handle: c.handle || '', members: c.members, owner: c.owner, admins: c.admins, pinned: c.pinned || 0, verified: c.verified ? 1 : 0, ro: c.ro || 0, seq: c.seq, read: c.read, last: vis[vis.length - 1] || null, unread, pref, created: c.created, count: c.members.length };
}
const listable = (c, uid) => (c.type === 'private' || c.type === 'saved') ? c.members.includes(uid) && visibleMsgs(c, uid).length > 0 : c.members.includes(uid);
function usersFor(chats) { const out = {}; for (const c of chats) for (const m of c.members) if (!out[m] && db.users[m]) out[m] = pub(db.users[m]); return out; }
function peersOf(uid) { const out = new Set(); for (const cid of userChats.get(uid) || []) for (const m of db.chats[cid]?.members || []) if (m !== uid) out.add(m); for (const x of db.users[uid]?.contacts || []) out.add(x); return out; }
function toUsers(uids, obj, except) { for (const uid of uids) for (const p of conns.get(uid) || []) if (p !== except) p.push(obj); }
function pushChat(c, uids) { for (const uid of uids || c.members) if (conns.has(uid)) toUsers([uid], { ev: 'chat', chat: chatView(c, uid), users: usersFor([c]) }); }
function addMsg(c, msg, except) {
  msg.id = ++c.seq; msg.cid = c.id; msg.at = msg.at || now();
  const a = msgsOf(c.id); a.push(msg); if (a.length > MAX_MSGS) a.splice(0, a.length - MAX_MSGS);
  if (c.seq === 1 && (c.type === 'private' || c.type === 'saved')) pushChat(c); // получатель узнаёт о чате с первым сообщением
  toUsers(c.members, { ev: 'msg', msg }, except); save();
  return msg;
}
const sysMsg = (c, text) => addMsg(c, { from: SYSTEM, text, sys: 1 });

/* ---------------- сообщения ---------------- */
const MEDIA = { img: 1, voice: 1, file: 1, vnote: 1 };
function cleanMedia(m, uid) {
  if (!m) return undefined;
  if (m.k === 'poll') {
    const o = (Array.isArray(m.o) ? m.o : []).map(x => clean(x, 80)).filter(Boolean).slice(0, 8), qn = clean(m.q, 200);
    if (!qn || o.length < 2) fail('bad_poll', 'Нужен вопрос и минимум два варианта');
    return { k: 'poll', q: qn, o, votes: {} };
  }
  const f = db.files[m.id]; if (!MEDIA[m.k] || !f) fail('bad_media');
  const out = { k: m.k, id: m.id, s: f.size };
  if (m.k === 'img') { out.w = Math.min(+m.w || 0, 8192); out.h = Math.min(+m.h || 0, 8192); }
  if (m.k === 'vnote') out.d = Math.min(+m.d || 1, 120);
  if (m.k === 'voice') { out.d = Math.min(+m.d || 1, 3600); if (Array.isArray(m.wv)) out.wv = m.wv.slice(0, 48).map(x => Math.max(0, Math.min(100, x | 0))); }
  if (m.k === 'file') out.n = clean(m.n, 120) || 'файл';
  return out;
}
function snip(msg) { return { id: msg.id, from: msg.from, text: clean(msg.text || (msg.call ? 'Звонок' : msg.media ? (msg.media.k === 'poll' ? 'Опрос: ' + msg.media.q : { img: 'Фото', voice: 'Голосовое сообщение', vnote: 'Видеосообщение', file: 'Файл' }[msg.media.k]) : ''), 120), k: msg.media?.k }; }
const checkChat = (uid, cid) => { const c = db.chats[cid]; if (!c || !c.members.includes(uid)) fail('no_chat'); return c; };

/* ---------------- WebSocket ---------------- */
class Peer {
  constructor(socket, u, sid, ip) { this.s = socket; this.uid = u.id; this.sid = sid; this.ip = ip; this.buf = Buffer.alloc(0); this.frag = []; this.alive = true; this.tokens = 40; this.last = now(); this.closed = false; }
  frame(op, payload) {
    if (this.closed || !this.s.writable) return;
    const len = payload.length; let h;
    if (len < 126) h = Buffer.from([0x80 | op, len]);
    else if (len < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(len, 2); }
    else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(len), 2); }
    this.s.write(Buffer.concat([h, payload]));
  }
  push(obj) { this.frame(1, Buffer.from(JSON.stringify(obj))); }
  close() { try { this.frame(8, Buffer.alloc(0)); this.s.end(); } catch (e) { } }
  data(chunk) {
    this.buf = Buffer.concat([this.buf, chunk]);
    for (; ;) {
      const b = this.buf; if (b.length < 2) return;
      const fin = b[0] & 0x80, op = b[0] & 15, masked = b[1] & 0x80; let len = b[1] & 127, off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
      if (len > 1e6) return this.s.destroy();
      let mask = null; if (masked) { if (b.length < off + 4) return; mask = b.subarray(off, off + 4); off += 4; }
      if (b.length < off + len) return;
      const pl = Buffer.from(b.subarray(off, off + len)); if (mask) for (let i = 0; i < pl.length; i++) pl[i] ^= mask[i & 3];
      this.buf = b.subarray(off + len);
      if (op === 8) { this.close(); return; }
      if (op === 9) { this.frame(10, pl); continue; }
      if (op === 10) { this.alive = true; continue; }
      if (op === 1 || op === 0) { this.frag.push(pl); if (fin) { const text = Buffer.concat(this.frag).toString('utf8'); this.frag = []; this.message(text); } }
    }
  }
  message(text) {
    this.alive = true; let m; try { m = JSON.parse(text); } catch (e) { return; }
    if (!m || typeof m.op !== 'string') return;
    if (!take(this)) return this.push({ rid: m.rid, err: 'slow_down' });
    run(this, m).then(res => { if (m.rid != null) this.push({ rid: m.rid, ok: 1, ...(res || {}) }); })
      .catch(e => { if (!(e instanceof Err)) console.error('ошибка', m.op, e); if (m.rid != null) this.push({ rid: m.rid, err: e instanceof Err ? e.code : 'server_error', text: e instanceof Err ? e.message : undefined }); });
  }
}
function take(p) { const t = now(); p.tokens = Math.min(40, p.tokens + (t - p.last) / 150); p.last = t; if (p.tokens < 1) return false; p.tokens--; return true; }
async function runSafe(p, m) {
  try { return { ok: 1, ...((await run(p, m)) || {}) }; }
  catch (e) { if (!(e instanceof Err)) console.error('ошибка', m.op, e); return { err: e instanceof Err ? e.code : 'server_error', text: e instanceof Err ? e.message : undefined }; }
}
/* запасной канал без WebSocket: события идут по SSE, команды по POST /api/op (проходит через любые прокси) */
class SsePeer {
  constructor(res, u, sid, ip, cid) { this.res = res; this.s = res.socket; this.uid = u.id; this.sid = sid; this.ip = ip; this.cid = cid; this.tokens = 40; this.last = now(); this.alive = true; this.closed = false; }
  push(obj) { if (!this.closed) try { this.res.write('data: ' + JSON.stringify(obj) + '\n\n'); } catch (e) { } }
  frame(op) { if (op === 9 && !this.closed) try { this.res.write(': ping\n\n'); } catch (e) { } this.alive = true; }
  close() { try { this.res.end(); } catch (e) { } }
}
/* третий запасной канал: длинные запросы. Работает через туннели и прокси, которые отдают ответ только целиком */
class LpPeer {
  constructor(u, sid, ip, cid) { this.uid = u.id; this.sid = sid; this.ip = ip; this.cid = cid; this.q = []; this.seq = 0; this.waiter = null; this.tokens = 40; this.last = now(); this.alive = true; this.closed = false; this.lastPoll = now(); this.s = { destroy: () => { } }; }
  push(obj) { if (this.closed) return; this.q.push({ s: ++this.seq, d: obj }); if (this.q.length > 1000) { this.q = [{ s: ++this.seq, d: { ev: 'resync' } }]; } this.flush(); }
  flush() { if (this.waiter && this.q.length) { const w = this.waiter; this.waiter = null; clearTimeout(w.t); w.send(); } }
  frame() { this.alive = true; }
  close() { if (this.waiter) { const w = this.waiter; this.waiter = null; clearTimeout(w.t); w.send(); } }
}
const sse = new Map(); // SSE- и long-poll-соединения по идентификатору
setInterval(() => { for (const [cid, p] of sse) if (p instanceof LpPeer && now() - p.lastPoll > 45000) { sse.delete(cid); detach(p); } }, 10000).unref();
function attach(p, u) {
  const first = !online(u.id);
  if (!conns.has(u.id)) conns.set(u.id, new Set()); conns.get(u.id).add(p);
  u.seen = now();
  if (first && !u.system && !u.hideSeen) toUsers(peersOf(u.id), { ev: 'presence', id: u.id, online: true, seen: u.seen });
  p.push(hello(u));
}
function detach(p) {
  if (p.closed) return; p.closed = true; const u = db.users[p.uid], set = conns.get(p.uid); set?.delete(p);
  if (set && !set.size) { conns.delete(p.uid); if (!u) return; u.seen = now(); save(); if (!u.hideSeen) toUsers(peersOf(u.id), { ev: 'presence', id: u.id, online: false, seen: u.seen }); for (const c of [...calls.values()]) if (c.from === u.id || c.to === u.id) finishCall(c, c.state === 'active' ? 'ended' : 'missed', u.id); }
}
async function run(p, m) {
  const u = db.users[p.uid]; if (!u || u.banned || u.deleted) { p.close(); fail('banned'); }
  const isAdm = m.op.startsWith('admin.'), name = isAdm ? m.op.slice(6) : m.op, table = isAdm ? ADMIN : OPS;
  if (isAdm && u.role !== 'admin') fail('forbidden');
  if (!Object.hasOwn(table, name)) fail('bad_op');
  const fn = table[name];
  if (db.cfg.maintenance && u.role !== 'admin' && /^(send|edit|chat\.)/.test(m.op)) fail('maintenance', 'Идут технические работы');
  const s = u.sessions.find(x => x.id === p.sid); if (s) s.last = now();
  return fn(p, u, m);
}

/* ---------------- операции пользователя ---------------- */
function hello(u) {
  const chats = Object.values(db.chats).filter(c => listable(c, u.id));
  const ids = new Set(); for (const c of chats) c.members.forEach(x => ids.add(x)); (u.contacts || []).forEach(x => ids.add(x));
  const users = {}; for (const id of ids) if (db.users[id]) users[id] = pub(db.users[id]);
  users[u.id] = pub(u);
  return { ev: 'hello', me: mine(u), users, chats: chats.map(c => chatView(c, u.id)), cfg: clientCfg(), now: now(), version: VERSION };
}
function iceServers() {
  const out = [], st = String(db.cfg.stun || '').split(',').map(x => x.trim()).filter(Boolean);
  if (st.length) out.push({ urls: st });
  if (process.env.KRYLO_TURN_URL) out.push({ urls: process.env.KRYLO_TURN_URL.split(','), username: process.env.KRYLO_TURN_USER || '', credential: process.env.KRYLO_TURN_PASS || '' });
  return out;
}
function clientCfg() { const { rules, banner, botHello, botBio, registration, maintenance, welcome, termsVersion } = db.cfg; return { rules, banner, botHello, botBio, registration, maintenance, welcome, termsVersion, ice: iceServers() }; }
const byInvite = code => { code = String(code || '').trim(); return code ? Object.values(db.chats).find(c => c.invite === code) : null; };

/* ---------- звонки (сигналинг WebRTC) ---------- */
const calls = new Map();
const busy = uid => { for (const c of calls.values()) if (c.from === uid || c.to === uid) return true; return false; };
function finishCall(call, status, by) {
  if (!calls.delete(call.id)) return; clearTimeout(call.timer);
  const dur = call.startedAt ? Math.round((now() - call.startedAt) / 1000) : 0;
  toUsers([call.from, call.to], { ev: 'call.end', id: call.id, status, by: by || null });
  const c = getPrivate(call.from, call.to), base = call.video ? 'Видеозвонок' : 'Звонок';
  addMsg(c, { from: call.from, text: base + ({ missed: ': пропущен', declined: ': отклонён', ended: '' }[status] || ''), call: { video: call.video ? 1 : 0, status, dur } });
}

const OPS = {
  async ping() { return { t: now() }; },
  async send(p, u, m) {
    const c = checkChat(u.id, m.cid);
    if (c.ro && u.role !== 'admin') fail('readonly', 'Сюда нельзя писать');
    if (c.type === 'channel' && !isAdminOf(c, u.id)) fail('forbidden', 'В канал пишут только администраторы');
    if (c.type === 'private') { const o = c.members.find(x => x !== u.id); const ou = db.users[o]; if (!ou || ou.deleted) fail('gone', 'Аккаунт удалён'); if (ou.blocked?.includes(u.id)) fail('blocked', 'Пользователь ограничил входящие сообщения'); if (u.blocked?.includes(o)) fail('blocked_by_me', 'Ты заблокировал этого пользователя. Разблокируй его, чтобы писать'); }
    const lid = m.lid ? clean(m.lid, 40) : '';
    if (lid) { const a = msgsOf(c.id); for (let i = a.length - 1; i >= 0 && i >= a.length - 30; i--) if (a[i].lid === lid && a[i].from === u.id) return { msg: a[i] }; }
    const text = clean(m.text, MAX_TEXT), media = cleanMedia(m.media, u.id);
    if (!text && !media) fail('empty');
    const msg = { from: u.id, text };
    if (lid) msg.lid = lid;
    if (media) msg.media = media;
    if (m.reply) { const r = msgsOf(c.id).find(x => x.id === +m.reply); if (r) msg.reply = snip(r); }
    if (m.fwd) msg.fwd = clean(m.fwd, 60);
    addMsg(c, msg, p); c.read[u.id] = c.seq; save();
    return { msg };
  },
  async edit(p, u, m) {
    const c = checkChat(u.id, m.cid), msg = msgsOf(c.id).find(x => x.id === +m.id);
    if (!msg || msg.from !== u.id || msg.sys) fail('forbidden');
    const text = clean(m.text, MAX_TEXT); if (!text && !msg.media) fail('empty');
    msg.text = text; msg.edited = now(); toUsers(c.members, { ev: 'edit', cid: c.id, id: msg.id, text, edited: msg.edited }, p); save();
    return { edited: msg.edited };
  },
  async del(p, u, m) {
    const c = checkChat(u.id, m.cid), a = msgsOf(c.id), ids = (m.ids || []).map(Number).slice(0, 100), gone = [];
    for (const id of ids) { const i = a.findIndex(x => x.id === id); if (i < 0) continue; const msg = a[i]; if (msg.from !== u.id && !(c.type !== 'private' && isAdminOf(c, u.id))) continue; a.splice(i, 1); gone.push(id); if (c.pinned === id) c.pinned = 0; }
    if (gone.length) { toUsers(c.members, { ev: 'del', cid: c.id, ids: gone }, p); save(); }
    return { ids: gone };
  },
  async read(p, u, m) {
    const c = checkChat(u.id, m.cid), up = Math.min(+m.upTo || 0, c.seq);
    if (up > (c.read[u.id] || 0)) { c.read[u.id] = up; toUsers(c.members, { ev: 'read', cid: c.id, uid: u.id, upTo: up }, p); save(); }
  },
  async typing(p, u, m) { const c = checkChat(u.id, m.cid); toUsers(c.members, { ev: 'typing', cid: c.id, uid: u.id, kind: m.kind === 'voice' ? 'voice' : 'text' }, p); },
  async react(p, u, m) {
    const c = checkChat(u.id, m.cid), msg = msgsOf(c.id).find(x => x.id === +m.id); if (!msg) fail('no_msg');
    const key = ['heart', 'like', 'fire', 'laugh', 'wow', 'sad'].includes(m.r) ? m.r : null;
    msg.react = msg.react || {}; if (!key || msg.react[u.id] === key) delete msg.react[u.id]; else msg.react[u.id] = key;
    if (!Object.keys(msg.react).length) delete msg.react;
    toUsers(c.members, { ev: 'react', cid: c.id, id: msg.id, react: msg.react || {} }); save();
  },
  async pin(p, u, m) {
    const c = checkChat(u.id, m.cid); if (c.type !== 'private' && !isAdminOf(c, u.id)) fail('forbidden');
    c.pinned = m.id ? +m.id : 0; pushChat(c); save();
  },
  async history(p, u, m) {
    const c = checkChat(u.id, m.cid), a = visibleMsgs(c, u.id), lim = Math.min(+m.limit || 40, 100);
    if (m.after != null) {
      const out = a.filter(x => x.id > +m.after);
      if (out.length > 200) return { msgs: out.slice(-50), reset: 1 };
      return { msgs: out };
    }
    const before = m.before ? +m.before : Infinity, out = [];
    for (let i = a.length - 1; i >= 0 && out.length < lim; i--) if (a[i].id < before) out.push(a[i]);
    out.reverse(); return { msgs: out, more: out.length === lim && out[0] && a.indexOf(out[0]) > 0 };
  },
  async 'poll.vote'(p, u, m) {
    const c = checkChat(u.id, m.cid), msg = msgsOf(c.id).find(x => x.id === +m.id);
    if (!msg || msg.media?.k !== 'poll') fail('no_msg'); const pl = msg.media, o = m.opt === null ? -1 : +m.opt;
    if (o === -1) delete pl.votes[u.id]; else { if (!(o >= 0 && o < pl.o.length)) fail('bad_opt'); pl.votes[u.id] = o; }
    toUsers(c.members, { ev: 'poll', cid: c.id, id: msg.id, votes: pl.votes }); save();
  },
  async 'chat.invite'(p, u, m) {
    const c = checkChat(u.id, m.cid); if ((c.type !== 'group' && c.type !== 'channel') || !isAdminOf(c, u.id)) fail('forbidden', 'Ссылку создают администраторы');
    if (m.reset || !c.invite) { c.invite = rid(6); save(); } return { code: c.invite };
  },
  async 'chat.preview'(p, u, m) {
    const c = byInvite(m.code); if (!c) fail('bad_invite', 'Ссылка недействительна или устарела');
    return { chat: { id: c.id, type: c.type, title: c.title, about: c.about, avatar: c.avatar, verified: c.verified ? 1 : 0, count: c.members.length, joined: c.members.includes(u.id) } };
  },
  async block(p, u, m) {
    const t = db.users[m.uid]; if (!t || t.system || t.id === u.id) fail('no_user');
    u.blocked = u.blocked || []; const i = u.blocked.indexOf(t.id);
    if (m.value) { if (i < 0) u.blocked.push(t.id); } else if (i >= 0) u.blocked.splice(i, 1);
    save(); toUsers([u.id], { ev: 'user', user: pub(u), me: mine(u) });
  },
  async 'call.invite'(p, u, m) {
    const t = db.users[m.to]; if (!t || t.system || t.deleted || t.banned || t.id === u.id) fail('no_user', 'Пользователь не найден');
    if (db.cfg.maintenance && u.role !== 'admin') fail('maintenance', 'Идут технические работы');
    if (t.blocked?.includes(u.id)) fail('blocked', 'Пользователь ограничил входящие'); if (u.blocked?.includes(t.id)) fail('blocked_by_me', 'Ты заблокировал этого пользователя');
    if (busy(u.id)) fail('busy', 'Ты уже в звонке'); if (busy(t.id)) fail('busy_user', 'Собеседник уже разговаривает'); if (!online(t.id)) { const c = getPrivate(u.id, t.id); addMsg(c, { from: u.id, text: (m.video ? 'Видеозвонок' : 'Звонок') + ': пропущен', call: { video: m.video ? 1 : 0, status: 'missed', dur: 0 } }); return { missed: 1 }; }
    const call = { id: rid(6), from: u.id, to: t.id, video: !!m.video, state: 'ringing', at: now() };
    call.timer = setTimeout(() => finishCall(call, 'missed'), 45000); calls.set(call.id, call);
    toUsers([t.id], { ev: 'call', call: { id: call.id, from: pub(u), video: call.video, ice: iceServers() } });
    return { id: call.id, ice: iceServers() };
  },
  async 'call.accept'(p, u, m) {
    const c = calls.get(m.id); if (!c || c.to !== u.id || c.state !== 'ringing') fail('no_call', 'Звонок уже завершён');
    c.state = 'active'; c.startedAt = now(); clearTimeout(c.timer);
    toUsers([c.from], { ev: 'call.accepted', id: c.id }); toUsers([u.id], { ev: 'call.taken', id: c.id }, p);
  },
  async 'call.decline'(p, u, m) { const c = calls.get(m.id); if (c && c.to === u.id && c.state === 'ringing') finishCall(c, 'declined', u.id); },
  async 'call.end'(p, u, m) {
    const c = calls.get(m.id); if (!c || (c.from !== u.id && c.to !== u.id)) return;
    finishCall(c, c.state === 'active' ? 'ended' : c.to === u.id ? 'declined' : 'missed', u.id);
  },
  async 'call.signal'(p, u, m) {
    const c = calls.get(m.id); if (!c || (c.from !== u.id && c.to !== u.id)) fail('no_call');
    if (JSON.stringify(m.data || {}).length > 30000) fail('too_big');
    toUsers([c.from === u.id ? c.to : c.from], { ev: 'call.signal', id: c.id, data: m.data });
  },
  async 'user.search'(p, u, m) {
    const q = clean(m.q, 40).toLowerCase().replace(/^@/, ''); if (q.length < 2) return { users: [], chats: [] };
    const users = Object.values(db.users).filter(x => !x.banned && !x.deleted && x.id !== u.id && (x.username.includes(q) || x.name.toLowerCase().includes(q))).slice(0, 20).map(pub);
    const chats = Object.values(db.chats).filter(c => c.type === 'channel' && c.handle && (c.handle.includes(q) || c.title.toLowerCase().includes(q))).slice(0, 10).map(c => ({ id: c.id, type: c.type, title: c.title, handle: c.handle, about: c.about, avatar: c.avatar, verified: c.verified ? 1 : 0, count: c.members.length, joined: c.members.includes(u.id) }));
    return { users, chats };
  },
  async 'user.get'(p, u, m) { const out = {}; for (const id of (m.ids || []).slice(0, 100)) if (db.users[id]) out[id] = pub(db.users[id]); return { users: out }; },
  async 'chat.open'(p, u, m) {
    if (m.uid === u.id) { const sc = getSaved(u.id); return { chat: chatView(sc, u.id), users: usersFor([sc]) }; }
    const o = db.users[m.uid]; if (!o || o.banned || o.deleted) fail('no_user', 'Пользователь не найден');
    const c = getPrivate(u.id, o.id); return { chat: chatView(c, u.id), users: usersFor([c]) };
  },
  async 'chat.create'(p, u, m) {
    const type = m.type === 'channel' ? 'channel' : 'group', title = clean(m.title, 60); if (title.length < 1) fail('bad_title', 'Нужно название');
    let handle = '';
    if (type === 'channel' && m.handle) { handle = clean(m.handle, 24).toLowerCase().replace(/^@/, ''); if (!USERNAME.test(handle)) fail('bad_handle', 'Адрес канала: латиница, цифры и _, от 3 символов'); if (Object.values(db.chats).some(x => x.handle === handle) || db.names[handle]) fail('taken', 'Этот адрес занят'); }
    const members = [...new Set([u.id, ...(type === 'group' ? (m.members || []) : [])])].filter(id => db.users[id] && !db.users[id].deleted && !db.users[id].banned).slice(0, 200);
    const c = { id: (type === 'group' ? 'g_' : 'c_') + rid(6), type, title, about: clean(m.about, 200), handle, owner: u.id, admins: [u.id], members, seq: 0, read: {}, created: now() };
    db.chats[c.id] = c; members.forEach(x => link(x, c.id));
    sysMsg(c, `${u.name} создал(а) ${type === 'group' ? 'группу' : 'канал'} «${title}»`); pushChat(c);
    return { chat: chatView(c, u.id), users: usersFor([c]) };
  },
  async 'chat.update'(p, u, m) {
    const c = checkChat(u.id, m.cid); if (c.type === 'private' || !isAdminOf(c, u.id)) fail('forbidden');
    if (m.title != null) { const t = clean(m.title, 60); if (!t) fail('bad_title'); if (t !== c.title) { c.title = t; sysMsg(c, `${u.name} изменил(а) название на «${t}»`); } }
    if (m.about != null) c.about = clean(m.about, 200);
    if (m.avatar != null) c.avatar = db.files[m.avatar] ? m.avatar : '';
    pushChat(c); save(); return { chat: chatView(c, u.id) };
  },
  async 'chat.add'(p, u, m) {
    const c = checkChat(u.id, m.cid); if ((c.type !== 'group' && c.type !== 'channel') || !isAdminOf(c, u.id)) fail('forbidden');
    const add = [...new Set(m.uids || [])].filter(id => db.users[id] && !db.users[id].deleted && !db.users[id].banned && !c.members.includes(id));
    for (const id of add) { c.members.push(id); link(id, c.id); if (c.type === 'group') sysMsg(c, `${u.name} добавил(а) ${db.users[id].name}`); }
    pushChat(c); save(); return { chat: chatView(c, u.id), users: usersFor([c]) };
  },
  async 'chat.kick'(p, u, m) {
    const c = checkChat(u.id, m.cid); if (c.type === 'private' || !isAdminOf(c, u.id) || m.uid === c.owner) fail('forbidden');
    if (!c.members.includes(m.uid)) fail('no_user');
    c.members = c.members.filter(x => x !== m.uid); c.admins = c.admins.filter(x => x !== m.uid); userChats.get(m.uid)?.delete(c.id);
    sysMsg(c, `${u.name} удалил(а) ${db.users[m.uid]?.name || 'участника'}`);
    toUsers([m.uid], { ev: 'gone', cid: c.id }); pushChat(c); save(); return { chat: chatView(c, u.id) };
  },
  async 'chat.leave'(p, u, m) {
    const c = checkChat(u.id, m.cid); if (c.type === 'private') fail('forbidden');
    c.members = c.members.filter(x => x !== u.id); c.admins = c.admins.filter(x => x !== u.id); userChats.get(u.id)?.delete(c.id);
    if (c.owner === u.id) { c.owner = c.admins[0] || c.members[0] || null; if (c.owner && !c.admins.includes(c.owner)) c.admins.push(c.owner); }
    if (!c.members.length) { delete db.chats[c.id]; delete db.msgs[c.id]; }
    else { if (c.type === 'group') sysMsg(c, `${u.name} покинул(а) группу`); pushChat(c); }
    toUsers([u.id], { ev: 'gone', cid: c.id }); save();
  },
  async 'chat.join'(p, u, m) {
    const c = m.code ? byInvite(m.code) : db.chats[m.cid];
    if (!c || (c.type !== 'group' && c.type !== 'channel') || (!m.code && (c.type !== 'channel' || !c.handle))) fail('no_chat', 'Чат не найден или ссылка устарела');
    if (!c.members.includes(u.id)) { c.members.push(u.id); link(u.id, c.id); if (c.type === 'group') sysMsg(c, `${u.name} вступил(а) по ссылке`); save(); }
    pushChat(c, c.type === 'group' ? undefined : [u.id]); return { chat: chatView(c, u.id), users: usersFor([c]) };
  },
  async 'chat.clear'(p, u, m) {
    const c = checkChat(u.id, m.cid); u.prefs[c.id] = { ...(u.prefs[c.id] || {}), clear: c.seq }; c.read[u.id] = c.seq;
    save(); toUsers([u.id], { ev: 'chat', chat: chatView(c, u.id), users: {}, cleared: 1 });
  },
  async pref(p, u, m) {
    const c = checkChat(u.id, m.cid), cur = { ...(u.prefs[c.id] || {}) };
    for (const k of ['pin', 'mute', 'arch']) if (m[k] != null) { if (m[k]) cur[k] = 1; else delete cur[k]; }
    u.prefs[c.id] = cur; save(); toUsers([u.id], { ev: 'pref', cid: c.id, pref: cur });
  },
  async 'contact.add'(p, u, m) { if (!db.users[m.uid] || m.uid === u.id) fail('no_user'); if (!u.contacts.includes(m.uid)) u.contacts.push(m.uid); save(); toUsers([u.id], { ev: 'contacts', contacts: u.contacts, users: { [m.uid]: pub(db.users[m.uid]) } }); },
  async 'contact.del'(p, u, m) { u.contacts = u.contacts.filter(x => x !== m.uid); save(); toUsers([u.id], { ev: 'contacts', contacts: u.contacts, users: {} }); },
  async 'profile.update'(p, u, m) {
    if (m.name != null) { const n = clean(m.name, 40); if (n.length < 1) fail('bad_name', 'Имя не может быть пустым'); u.name = n; }
    if (m.bio != null) u.bio = clean(m.bio, 120);
    if (m.hideSeen != null) u.hideSeen = !!m.hideSeen;
    if (m.avatar != null) u.avatar = m.avatar && db.files[m.avatar] ? m.avatar : '';
    if (m.username != null) {
      const nu = clean(m.username, 24).toLowerCase().replace(/^@/, '');
      if (nu !== u.username) {
        if (!USERNAME.test(nu)) fail('bad_username', 'Имя пользователя: латиница, цифры и _, от 3 символов');
        if (db.names[nu] || Object.values(db.chats).some(c => c.handle === nu)) fail('taken', 'Это имя занято');
        delete db.names[u.username]; u.username = nu; db.names[nu] = u.id;
      }
    }
    save(); toUsers(peersOf(u.id), { ev: 'user', user: pub(u) }); toUsers([u.id], { ev: 'user', user: pub(u), me: mine(u) });
    return { me: mine(u) };
  },
  async 'password.change'(p, u, m) {
    if (!eq(await scrypt(String(m.old || ''), u.salt), u.hash)) fail('bad_pass', 'Старый пароль неверный');
    const np = String(m.next || ''); if (np.length < 6 || np.length > 64) fail('weak_pass', 'Пароль от 6 до 64 символов');
    u.salt = rid(12); u.hash = await scrypt(np, u.salt); dropAllSessions(u, p.sid); save();
  },
  async 'verify.request'(p, u, m) {
    if (u.verified) fail('already', 'Аккаунт уже подтверждён');
    u.verifyReq = { at: now(), note: clean(m.note, 200) }; save();
    toUsers(Object.values(db.users).filter(x => x.role === 'admin').map(x => x.id), { ev: 'adminPing', what: 'verify' });
    toUsers([u.id], { ev: 'user', user: pub(u), me: mine(u) });
  },
  async 'sessions.list'(p, u) { return { sessions: u.sessions.map(s => ({ id: s.id, device: s.device, created: s.created, last: s.last, ip: s.ip, current: s.id === p.sid, online: [...(conns.get(u.id) || [])].some(x => x.sid === s.id) })) }; },
  async logout(p, u) { setTimeout(() => dropSession(u, p.sid), 50); },
  async 'sessions.kill'(p, u, m) { if (m.id === p.sid) fail('forbidden'); dropSession(u, m.id); },
  async 'sessions.killOthers'(p, u) { dropAllSessions(u, p.sid); },
  async 'account.delete'(p, u, m) {
    if (u.role === 'admin' && Object.values(db.users).filter(x => x.role === 'admin' && !x.deleted).length < 2) fail('last_admin', 'Это последний администратор');
    if (!eq(await scrypt(String(m.password || ''), u.salt), u.hash)) fail('bad_pass', 'Пароль неверный');
    wipeUser(u);
  }
};
function wipeUser(u) {
  const peers = peersOf(u.id);
  dropAllSessions(u); delete db.names[u.username]; u.deleted = true; u.name = 'Удалённый аккаунт'; u.bio = ''; u.avatar = ''; u.verified = false; u.contacts = [];
  u.username = 'deleted_' + u.id; u.hash = ''; u.salt = '';
  for (const cid of [...(userChats.get(u.id) || [])]) {
    const c = db.chats[cid]; if (!c || c.type === 'private') continue;
    c.members = c.members.filter(x => x !== u.id); c.admins = (c.admins || []).filter(x => x !== u.id);
    if (c.owner === u.id) { c.owner = c.admins[0] || c.members[0] || null; if (c.owner && !c.admins.includes(c.owner)) c.admins.push(c.owner); }
    if (!c.members.length) { delete db.chats[cid]; delete db.msgs[cid]; } else pushChat(c);
  }
  userChats.delete(u.id); save(); toUsers(peers, { ev: 'user', user: pub(u) });
}

/* ---------------- операции администратора ---------------- */
let sentCache = { at: 0, map: {} };
function sentCounts() { if (now() - sentCache.at < 30000) return sentCache.map; const map = {}; for (const a of Object.values(db.msgs)) for (const x of a) if (!x.sys) map[x.from] = (map[x.from] || 0) + 1; sentCache = { at: now(), map }; return map; }
const adminUser = u => ({ ...pub(u), created: u.created, role: u.role, banned: !!u.banned, verifyReq: u.verifyReq || null, sessions: u.sessions.length, sent: sentCounts()[u.id] || 0, chats: userChats.get(u.id)?.size || 0 });
const ADMIN = {
  async stats() {
    const users = Object.values(db.users).filter(u => !u.system && !u.deleted), chats = Object.values(db.chats);
    let messages = 0; for (const a of Object.values(db.msgs)) messages += a.length;
    const bytes = Object.values(db.files).reduce((n, f) => n + f.size, 0);
    return { stats: { users: users.length, online: [...conns.keys()].filter(id => !db.users[id].system).length, sockets: [...conns.values()].reduce((n, s) => n + s.size, 0), banned: users.filter(u => u.banned).length, admins: users.filter(u => u.role === 'admin').length, verified: users.filter(u => u.verified).length, pending: users.filter(u => u.verifyReq && !u.verified).length, privateChats: chats.filter(c => c.type === 'private').length, groups: chats.filter(c => c.type === 'group').length, channels: chats.filter(c => c.type === 'channel').length, messages, files: Object.keys(db.files).length, bytes, uptime: Math.floor((now() - STARTED) / 1000), calls: calls.size, version: VERSION, memory: process.memoryUsage().rss, node: process.version, addresses: lanAddresses().map(a => `http://${a}:${PORT}`) }, cfg: db.cfg };
  },
  async users(p, u, m) {
    const q = clean(m.q, 40).toLowerCase().replace(/^@/, ''), f = m.filter || 'all';
    let a = Object.values(db.users).filter(x => !x.system && !x.deleted);
    if (q) a = a.filter(x => x.username.includes(q) || x.name.toLowerCase().includes(q));
    if (f === 'pending') a = a.filter(x => x.verifyReq && !x.verified);
    else if (f === 'banned') a = a.filter(x => x.banned);
    else if (f === 'admins') a = a.filter(x => x.role === 'admin');
    else if (f === 'verified') a = a.filter(x => x.verified);
    a.sort((x, y) => (y.seen || 0) - (x.seen || 0));
    const off = +m.offset || 0;
    return { users: a.slice(off, off + 50).map(adminUser), total: a.length };
  },
  async user(p, u, m) {
    const t = db.users[m.uid]; if (!t || t.system || t.deleted) fail('no_user');
    let extra = {};
    switch (m.action) {
      case 'verify': t.verified = true; delete t.verifyReq; break;
      case 'unverify': t.verified = false; delete t.verifyReq; break;
      case 'deny': delete t.verifyReq; break;
      case 'ban': if (t.id === u.id) fail('forbidden', 'Нельзя заблокировать себя'); t.banned = true; t.banReason = clean(m.value, 100); dropAllSessions(t); for (const x of [...(conns.get(t.id) || [])]) { x.push({ ev: 'banned' }); x.close(); } break;
      case 'unban': t.banned = false; delete t.banReason; break;
      case 'promote': t.role = 'admin'; t.verified = true; break;
      case 'demote': if (t.id === u.id && Object.values(db.users).filter(x => x.role === 'admin' && !x.deleted).length < 2) fail('last_admin', 'Это последний администратор'); t.role = 'user'; break;
      case 'kick': dropAllSessions(t); break;
      case 'resetpass': { const np = rid(5); t.salt = rid(12); t.hash = await scrypt(np, t.salt); dropAllSessions(t); extra = { password: np }; break; }
      case 'delete': if (t.id === u.id) fail('forbidden', 'Нельзя удалить себя'); wipeUser(t); save(); return { user: null };
      default: fail('bad_action');
    }
    save(); toUsers(peersOf(t.id), { ev: 'user', user: pub(t) }); toUsers([t.id], { ev: 'user', user: pub(t), me: mine(t) });
    return { user: adminUser(t), ...extra };
  },
  async 'cfg.set'(p, u, m) {
    const c = db.cfg;
    if (m.registration != null) c.registration = !!m.registration;
    if (m.maintenance != null) c.maintenance = !!m.maintenance;
    for (const [k, n] of [['banner', 200], ['welcome', 500], ['botHello', 200], ['botBio', 100], ['stun', 300]]) if (m[k] != null) c[k] = clean(m[k], n);
    if (Array.isArray(m.rules)) c.rules = m.rules.slice(0, 50).map(r => ({ q: clean(r.q, 60).toLowerCase(), a: clean(r.a, 500) })).filter(r => r.q && r.a);
    save();
    const pc = clientCfg();
    for (const set of conns.values()) for (const x of set) x.push({ ev: 'cfg', cfg: pc });
    return { cfg: c };
  },
  async broadcast(p, u, m) {
    const text = clean(m.text, MAX_TEXT); if (!text) fail('empty');
    let n = 0;
    for (const t of Object.values(db.users)) { if (t.system || t.deleted || t.banned) continue; const c = getPrivate(SYSTEM, t.id); c.ro = 1; addMsg(c, { from: SYSTEM, text }); n++; }
    return { sent: n };
  },
  async chats() {
    return { chats: Object.values(db.chats).filter(c => c.type === 'group' || c.type === 'channel').map(c => ({ id: c.id, type: c.type, title: c.title, handle: c.handle, verified: c.verified ? 1 : 0, members: c.members.length, messages: (db.msgs[c.id] || []).length, owner: db.users[c.owner]?.username || '' })) };
  },
  async 'chat.delete'(p, u, m) {
    const c = db.chats[m.cid]; if (!c || c.type === 'private') fail('no_chat');
    for (const id of c.members) userChats.get(id)?.delete(c.id);
    toUsers(c.members, { ev: 'gone', cid: c.id }); delete db.chats[c.id]; delete db.msgs[c.id]; save();
  },
  async 'chat.verify'(p, u, m) {
    const c = db.chats[m.cid]; if (!c || (c.type !== 'group' && c.type !== 'channel')) fail('no_chat');
    c.verified = !!m.value; save(); pushChat(c); return { verified: c.verified ? 1 : 0 };
  },
  async cleanup() {
    const used = new Set(); for (const a of Object.values(db.msgs)) for (const x of a) if (x.media) used.add(x.media.id);
    for (const x of Object.values(db.users)) if (x.avatar) used.add(x.avatar); for (const c of Object.values(db.chats)) if (c.avatar) used.add(c.avatar);
    let n = 0, bytes = 0; for (const [id, f] of Object.entries(db.files)) if (!used.has(id) && now() - f.at > 3600e3) { try { fs.unlinkSync(path.join(FILES, id)); } catch (e) { } bytes += f.size; delete db.files[id]; n++; }
    save(); return { removed: n, bytes };
  }
};

/* ---------------- HTTP ---------------- */
const CORS = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Methods': 'GET,POST,OPTIONS', 'Access-Control-Allow-Headers': 'Content-Type,Authorization', 'Access-Control-Allow-Private-Network': 'true', 'Access-Control-Max-Age': '600' };
const send = (res, code, obj, extra) => { const body = typeof obj === 'string' ? obj : JSON.stringify(obj); res.writeHead(code, { 'Content-Type': typeof obj === 'string' ? 'text/html; charset=utf-8' : 'application/json; charset=utf-8', 'Cache-Control': 'no-store', ...CORS, ...extra }); res.end(body); };
function body(req, max) {
  return new Promise((ok, no) => { const a = []; let n = 0; req.on('data', c => { n += c.length; if (n > max) { no(new Err('too_big', 'Файл слишком большой')); req.destroy(); } else a.push(c); }); req.on('end', () => ok(Buffer.concat(a))); req.on('error', no); });
}
const attempts = new Map();
function throttle(key) { const t = now(), a = (attempts.get(key) || []).filter(x => t - x < 600e3); if (a.length >= 10) return false; a.push(t); attempts.set(key, a); return true; }
setInterval(() => { const t = now(); for (const [k, a] of attempts) if (!a.some(x => t - x < 600e3)) attempts.delete(k); }, 600e3).unref();
const ipOf = req => (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').toString().split(',')[0].trim().replace('::ffff:', '');
function lanAddresses() { const out = []; for (const list of Object.values(os.networkInterfaces())) for (const i of list || []) if (i.family === 'IPv4' && !i.internal) out.push(i.address); return out; }
const publicCfg = () => ({ registration: db.cfg.registration, maintenance: db.cfg.maintenance, termsVersion: db.cfg.termsVersion });

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://x');
    if (req.method === 'OPTIONS') { res.writeHead(204, CORS); return res.end(); }
    if (url.pathname === '/api/ping') return send(res, 200, { ok: 1, app: 'krylo', version: VERSION, time: now(), online: conns.size, transports: ['ws', 'sse', 'poll'], ...publicCfg() });
    if (url.pathname === '/api/events' && req.method === 'GET') {
      const a = authToken(url.searchParams.get('t')); if (!a) return send(res, 401, { err: 'auth' });
      const cid = clean(url.searchParams.get('c'), 40).replace(/[^\w-]/g, '') || rid(6); sse.get(cid)?.close();
      res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-cache, no-transform', 'Connection': 'keep-alive', 'X-Accel-Buffering': 'no', ...CORS });
      res.write('retry: 3000\n: ' + ' '.repeat(2048) + '\n\n'); req.socket.setNoDelay(true); req.socket.setTimeout(0);
      const p = new SsePeer(res, a.u, a.sid, ipOf(req), cid); sse.set(cid, p);
      req.on('close', () => { if (sse.get(cid) === p) sse.delete(cid); detach(p); }); attach(p, a.u); return;
    }
    if (url.pathname === '/api/poll') {
      const a = authToken(url.searchParams.get('t')); if (!a) return send(res, 401, { err: 'auth' });
      const cid = clean(url.searchParams.get('c'), 40).replace(/[^\w-]/g, ''); if (!cid) return send(res, 400, { err: 'bad_conn' });
      let p = sse.get(cid); if (p && (!(p instanceof LpPeer) || p.uid !== a.u.id)) return send(res, 410, { err: 'gone' });
      if (!p) { p = new LpPeer(a.u, a.sid, ipOf(req), cid); sse.set(cid, p); attach(p, a.u); }
      const ack = +url.searchParams.get('a') || 0, wait = Math.min(Math.max(+url.searchParams.get('w') || 15, 3), 25) * 1000;
      p.q = p.q.filter(e => e.s > ack); p.lastPoll = now(); p.alive = true;
      if (p.waiter) { const w = p.waiter; p.waiter = null; clearTimeout(w.t); w.send(); }
      const reply = () => { if (res.writableEnded) return; send(res, 200, { events: p.q.slice(0, 100) }); };
      if (p.q.length) return reply();
      const w = { send: reply, t: setTimeout(() => { if (p.waiter === w) p.waiter = null; reply(); }, wait) }; p.waiter = w;
      res.on('close', () => { if (p.waiter === w) { p.waiter = null; clearTimeout(w.t); } });
      return;
    }
    if (url.pathname === '/api/op' && req.method === 'POST') {
      const a = authToken(url.searchParams.get('t')), p = sse.get(clean(url.searchParams.get('c'), 40));
      if (!a || !p || p.uid !== a.u.id) return send(res, 410, { err: 'gone' });
      const m = JSON.parse((await body(req, 200e3)).toString() || '{}'); if (!m || typeof m.op !== 'string') return send(res, 400, { err: 'bad_op' });
      if (!take(p)) return send(res, 200, { err: 'slow_down' });
      return send(res, 200, await runSafe(p, m));
    }
    if (url.pathname === '/api/session') return authToken(url.searchParams.get('t')) ? send(res, 200, { ok: 1 }) : send(res, 401, { err: 'auth' });
    if (url.pathname === '/api/register' && req.method === 'POST') {
      const ip = ipOf(req); if (!throttle('r' + ip)) return send(res, 429, { err: 'too_many', text: 'Слишком много попыток. Подожди несколько минут' });
      const m = JSON.parse((await body(req, 20e3)).toString() || '{}');
      if (!db.cfg.registration) return send(res, 403, { err: 'closed', text: 'Регистрация закрыта администратором' });
      if (!m.accept) return send(res, 400, { err: 'terms', text: 'Нужно принять условия использования' });
      const username = clean(m.username, 24).toLowerCase().replace(/^@/, ''), name = clean(m.name, 40) || username, pass = String(m.password || '');
      if (!USERNAME.test(username)) return send(res, 400, { err: 'bad_username', text: 'Имя пользователя: латиница, цифры и _, от 3 символов, с буквы' });
      if (pass.length < 6 || pass.length > 64) return send(res, 400, { err: 'weak_pass', text: 'Пароль от 6 до 64 символов' });
      if (db.names[username] || Object.values(db.chats).some(c => c.handle === username)) return send(res, 409, { err: 'taken', text: 'Это имя уже занято' });
      const first = !Object.values(db.users).some(x => x.role === 'admin');
      const u = await createUser(username, name, pass, first ? 'admin' : 'user');
      const c = getPrivate(SYSTEM, u.id); c.ro = 1; addMsg(c, { from: SYSTEM, text: db.cfg.welcome });
      return send(res, 200, { token: newSession(u, m.device, ip), me: mine(u) });
    }
    if (url.pathname === '/api/login' && req.method === 'POST') {
      const ip = ipOf(req), m = JSON.parse((await body(req, 20e3)).toString() || '{}');
      const username = clean(m.username, 24).toLowerCase().replace(/^@/, '');
      if (!throttle('l' + ip + username)) return send(res, 429, { err: 'too_many', text: 'Слишком много попыток. Подожди несколько минут' });
      const u = db.users[db.names[username]];
      if (!u || u.system || u.deleted || !(await scrypt(String(m.password || ''), u.salt).then(h => eq(h, u.hash)))) return send(res, 401, { err: 'bad_login', text: 'Неверное имя или пароль' });
      if (u.banned) return send(res, 403, { err: 'banned', text: 'Аккаунт заблокирован' + (u.banReason ? ': ' + u.banReason : '') });
      if (db.cfg.maintenance && u.role !== 'admin') return send(res, 503, { err: 'maintenance', text: 'Идут технические работы' });
      attempts.delete('l' + ip + username);
      return send(res, 200, { token: newSession(u, m.device, ip), me: mine(u) });
    }
    if (url.pathname === '/api/upload' && req.method === 'POST') {
      const a = authToken(url.searchParams.get('t')); if (!a) return send(res, 401, { err: 'auth' });
      const kind = LIMITS[url.searchParams.get('kind')] ? url.searchParams.get('kind') : 'file';
      const data = await body(req, LIMITS[kind]); if (!data.length) return send(res, 400, { err: 'empty' });
      const id = rid(12); fs.writeFileSync(path.join(FILES, id), data);
      const mime = clean(req.headers['content-type'], 80).replace(/[^a-z0-9.+\/-]/gi, '') || 'application/octet-stream';
      db.files[id] = { owner: a.u.id, kind, mime, size: data.length, at: now() }; save();
      return send(res, 200, { id, size: data.length });
    }
    if (url.pathname.startsWith('/f/')) {
      const a = authToken(url.searchParams.get('t')); if (!a) return send(res, 401, { err: 'auth' });
      const id = url.pathname.slice(3), f = db.files[id]; if (!f || !/^[a-f0-9]+$/.test(id)) return send(res, 404, { err: 'no_file' });
      const file = path.join(FILES, id);
      let st; try { st = fs.statSync(file); } catch (e) { return send(res, 404, { err: 'no_file' }); }
      const range = /bytes=(\d*)-(\d*)/.exec(req.headers.range || ''); let s = 0, e = st.size - 1, code = 200;
      const h = { 'Content-Type': f.mime, 'Cache-Control': 'private, max-age=31536000, immutable', 'Accept-Ranges': 'bytes', 'X-Content-Type-Options': 'nosniff', ...CORS };
      if (range) { if (range[1]) s = +range[1]; if (range[2]) e = Math.min(+range[2], st.size - 1); if (!range[1] && range[2]) { s = st.size - +range[2]; e = st.size - 1; } code = 206; h['Content-Range'] = `bytes ${s}-${e}/${st.size}`; }
      if (s > e || s >= st.size) { res.writeHead(416, CORS); return res.end(); }
      h['Content-Length'] = e - s + 1; res.writeHead(code, h);
      return fs.createReadStream(file, { start: s, end: e }).pipe(res);
    }
    const jm = /^\/j\/([a-f0-9]{6,32})$/.exec(url.pathname);
    if (jm) {
      const c = byInvite(jm[1]), esc = t => String(t).replace(/[&<>"]/g, x => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[x]));
      return send(res, 200, `<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><title>Приглашение в Крыло</title><body style="font:16px system-ui;background:#0f1630;color:#e8ecff;display:grid;place-items:center;min-height:100vh;margin:0"><div style="max-width:420px;padding:28px;text-align:center"><h1 style="margin:0 0 6px">${c ? esc(c.title) : 'Ссылка недействительна'}</h1><p style="opacity:.7;margin:0 0 18px">${c ? (c.type === 'channel' ? 'Канал' : 'Группа') + ' в Крыле · участников: ' + c.members.length : 'Попроси администратора прислать новую ссылку'}</p>${c ? '<p style="opacity:.85">Открой приложение Крыло, нажми «Вступить по ссылке» в боковом меню и вставь этот адрес.</p><p><code style="word-break:break-all;background:#ffffff18;padding:6px 10px;border-radius:8px">' + esc(req.headers.host || '') + '/j/' + jm[1] + '</code></p>' : ''}</div>`);
    }
    if (url.pathname === '/') {
      const addr = lanAddresses().map(a => `<code>http://${a}:${PORT}</code>`).join('<br>') || '<code>адрес не найден</code>';
      return send(res, 200, `<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><title>Крыло — сервер</title><body style="font:16px system-ui;background:#0f1630;color:#e8ecff;display:grid;place-items:center;min-height:100vh;margin:0"><div style="max-width:420px;padding:28px;text-align:center"><h1 style="margin:0 0 6px">Крыло</h1><p style="opacity:.7;margin:0 0 20px">Сервер работает. Версия ${VERSION}</p><p style="opacity:.7;margin:0 0 6px">Адрес для приложения:</p><p style="line-height:1.8">${addr}</p><p style="opacity:.5;font-size:13px">Онлайн: ${conns.size}</p></div>`);
    }
    send(res, 404, { err: 'not_found' });
  } catch (e) {
    if (e instanceof Err) return send(res, e.code === 'too_big' ? 413 : 400, { err: e.code, text: e.message });
    if (e instanceof SyntaxError) return send(res, 400, { err: 'bad_json' });
    console.error(e); try { send(res, 500, { err: 'server_error' }); } catch (x) { }
  }
});

server.on('upgrade', (req, socket) => {
  const url = new URL(req.url, 'http://x'), key = req.headers['sec-websocket-key'];
  const a = url.pathname === '/ws' && key && authToken(url.searchParams.get('t'));
  if (!a) { socket.write('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n'); return socket.destroy(); }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);
  socket.setNoDelay(true); socket.setTimeout(0);
  const u = a.u, p = new Peer(socket, u, a.sid, ipOf(req));
  attach(p, u);
  socket.on('data', c => { try { p.data(c); } catch (e) { socket.destroy(); } });
  const end = () => detach(p);
  socket.on('close', end); socket.on('error', end);
});
setInterval(() => { for (const set of conns.values()) for (const p of set) { if (!p.alive) { p.s.destroy(); continue; } p.alive = false; p.frame(9, Buffer.alloc(0)); } }, 25000).unref();

/* ---------------- первый запуск ---------------- */
(async () => {
  if (!Object.values(db.users).some(u => u.role === 'admin')) {
    console.log('\nАдминистратор ещё не создан: первый, кто зарегистрируется в приложении, станет администратором.');
    if (process.env.KRYLO_ADMIN_USER && process.env.KRYLO_ADMIN_PASS) {
      const name = process.env.KRYLO_ADMIN_USER.toLowerCase();
      if (USERNAME.test(name)) { await createUser(name, 'Администратор', process.env.KRYLO_ADMIN_PASS, 'admin'); console.log('Создан администратор из переменных окружения:', name); }
    }
  }
  server.listen(PORT, HOST, () => {
    console.log(`\nКрыло ${VERSION}: сервер запущен на порту ${PORT}`);
    console.log('Адреса для приложения:');
    console.log('  http://127.0.0.1:' + PORT + '  (это устройство)');
    for (const a of lanAddresses()) console.log('  http://' + a + ':' + PORT + '  (Wi-Fi / локальная сеть)');
    console.log('Данные лежат в: ' + DATA + '\n');
  });
})();

}

main().catch(e => {
  console.error('Ошибка запуска Крыла:', e);
  process.exit(1);
});
