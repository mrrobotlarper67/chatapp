import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { WebSocketServer } from 'ws';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT) || 3000;
const HOST = process.env.HOST || '127.0.0.1';
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || '';

const MAX_UPLOAD = 20 * 1024 * 1024;
const MAX_AVATAR = 256 * 1024;
const MAX_STORAGE = 5 * 1024 ** 3;
const MAX_TEXT = 2000;
const HISTORY_SEND = 60;
const HISTORY_KEEP = 1000;
const MAX_CONN_PER_IP = 5;
const ROOM_GRACE = 24 * 60 * 60 * 1000;
const PUBLIC_DIR = path.join(__dirname, 'public');
const UPLOADS = path.join(__dirname, 'uploads');
fs.mkdirSync(UPLOADS, { recursive: true });

// ---------------------------------------------------------------- helpers
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const uidOf = (token) => sha(token).slice(0, 16);
const TOKEN_RE = /^[A-Za-z0-9_-]{20,64}$/;
const NAME_RE = /^[\p{L}\p{N}_](?:[\p{L}\p{N}_.-]{0,18})[\p{L}\p{N}_]$/u;
const RESERVED = new Set(['admin', 'administrator', 'system', 'server', 'mod', 'moderator']);
const cleanText = (s) =>
  String(s ?? '').replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, '').trim().slice(0, MAX_TEXT);
const snippet = (t, n = 90) => (t.length > n ? t.slice(0, n) + '…' : t);
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };

function validEmoji(e) {
  return typeof e === 'string' && e.length > 0 && e.length <= 16 &&
    /^(?:\p{Extended_Pictographic}|\p{Emoji_Component})+$/u.test(e) && /\p{Extended_Pictographic}/u.test(e);
}

function normIp(ip) {
  ip = ip.replace(/^::ffff:/i, '');
  if (!ip.includes(':')) return ip;
  const [h, t] = ip.split('::');
  const head = h ? h.split(':') : [];
  const tail = t ? t.split(':') : [];
  const fill = t === undefined ? [] : Array(Math.max(0, 8 - head.length - tail.length)).fill('0');
  const full = [...head, ...fill, ...tail].slice(0, 8);
  return full.slice(0, 4).map((g) => parseInt(g || '0', 16).toString(16)).join(':') + '::/64';
}
function ipOf(req) {
  const raw = req.socket.remoteAddress || '';
  const local = raw === '127.0.0.1' || raw === '::1' || raw === '::ffff:127.0.0.1';
  if (local) {
    const xff = req.headers['x-forwarded-for'];
    if (xff) {
      const first = String(xff).split(',')[0].trim();
      if (first) return normIp(first);
    }
    const cf = req.headers['cf-connecting-ip'];
    if (cf) return normIp(String(cf).trim());
    const real = req.headers['x-real-ip'];
    if (real) return normIp(String(real).trim());
  }
  return normIp(String(raw || 'unknown').trim());
}

// ---------------------------------------------------------------- database
const db = new DatabaseSync(path.join(__dirname, 'chat.db'));
const oldCols = db.prepare('PRAGMA table_info(messages)').all().map((c) => c.name);
if (oldCols.length && !oldCols.includes('uid')) db.exec('DROP TABLE messages');
db.exec(`
  CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    uid TEXT NOT NULL, name TEXT NOT NULL, text TEXT NOT NULL DEFAULT '',
    ts INTEGER NOT NULL, edited INTEGER NOT NULL DEFAULT 0,
    reply_to INTEGER, fwd TEXT, file_id TEXT, mentions TEXT NOT NULL DEFAULT '[]'
  );
  CREATE TABLE IF NOT EXISTS reactions (
    msg_id INTEGER NOT NULL, emoji TEXT NOT NULL, uid TEXT NOT NULL, name TEXT NOT NULL,
    PRIMARY KEY (msg_id, emoji, uid)
  );
  CREATE TABLE IF NOT EXISTS files (
    id TEXT PRIMARY KEY, uid TEXT NOT NULL, name TEXT NOT NULL, mime TEXT NOT NULL,
    kind TEXT NOT NULL, size INTEGER NOT NULL, ts INTEGER NOT NULL
  );
  CREATE TABLE IF NOT EXISTS avatars (
    uid TEXT PRIMARY KEY, mime TEXT NOT NULL, data BLOB NOT NULL, ver INTEGER NOT NULL
  );
  CREATE TABLE IF NOT EXISTS bans (
    ip TEXT PRIMARY KEY, reason TEXT NOT NULL DEFAULT '', ts INTEGER NOT NULL, expires INTEGER
  );
`);
const q = {
  insMsg: db.prepare('INSERT INTO messages (uid,name,text,ts,reply_to,fwd,file_id,mentions) VALUES (?,?,?,?,?,?,?,?)'),
  selMsg: db.prepare('SELECT * FROM messages WHERE id=?'),
  recent: db.prepare('SELECT * FROM messages ORDER BY id DESC LIMIT ?'),
  updMsg: db.prepare('UPDATE messages SET text=?, edited=1, mentions=? WHERE id=?'),
  delMsg: db.prepare('DELETE FROM messages WHERE id=?'),
  selReacts: db.prepare('SELECT emoji,name FROM reactions WHERE msg_id=? ORDER BY rowid'),
  selReact: db.prepare('SELECT 1 FROM reactions WHERE msg_id=? AND emoji=? AND uid=?'),
  insReact: db.prepare('INSERT INTO reactions (msg_id,emoji,uid,name) VALUES (?,?,?,?)'),
  delReact: db.prepare('DELETE FROM reactions WHERE msg_id=? AND emoji=? AND uid=?'),
  delReactsOf: db.prepare('DELETE FROM reactions WHERE msg_id=?'),
  countEmoji: db.prepare('SELECT COUNT(DISTINCT emoji) c FROM reactions WHERE msg_id=?'),
  insFile: db.prepare('INSERT INTO files (id,uid,name,mime,kind,size,ts) VALUES (?,?,?,?,?,?,?)'),
  selFile: db.prepare('SELECT id,uid,name,mime,kind,size FROM files WHERE id=?'),
  delFile: db.prepare('DELETE FROM files WHERE id=?'),
  fileRefs: db.prepare('SELECT 1 FROM messages WHERE file_id=? LIMIT 1'),
  oldFiles: db.prepare('SELECT id FROM files WHERE ts<?'),
  storage: db.prepare('SELECT COALESCE(SUM(size),0) s FROM files'),
  getBan: db.prepare('SELECT * FROM bans WHERE ip=?'),
  putBan: db.prepare('INSERT OR REPLACE INTO bans (ip,reason,ts,expires) VALUES (?,?,?,?)'),
  delBan: db.prepare('DELETE FROM bans WHERE ip=?'),
  allBans: db.prepare('SELECT ip,reason,ts,expires FROM bans ORDER BY ts DESC'),
  expireBans: db.prepare('DELETE FROM bans WHERE expires IS NOT NULL AND expires<?'),
  putAvatar: db.prepare('INSERT OR REPLACE INTO avatars (uid,mime,data,ver) VALUES (?,?,?,?)'),
  getAvatar: db.prepare('SELECT mime,data FROM avatars WHERE uid=?'),
  delAvatar: db.prepare('DELETE FROM avatars WHERE uid=?'),
};
const avVer = new Map(db.prepare('SELECT uid,ver FROM avatars').all().map((r) => [r.uid, r.ver]));

// ---------------------------------------------------------------- state
const users = new Map();
const DM = new Map();
const rooms = new Map();
const muted = new Map();
const adminTokens = new Set();
const adminAttempts = new Map();
const ipConns = new Map();
const settings = { slow: 0 };

function isBanned(ip) {
  const b = q.getBan.get(ip);
  if (!b) return false;
  if (b.expires && b.expires < Date.now()) { q.delBan.run(ip); return false; }
  return true;
}
function muteLeft(uid) {
  const e = muted.get(uid);
  if (!e) return 0;
  if (e < Date.now()) { muted.delete(uid); return 0; }
  return Math.ceil((e - Date.now()) / 60000);
}

// ---------------------------------------------------------------- files
function kindOf(mime) {
  if (/^image\/(png|jpe?g|gif|webp|avif|bmp)$/.test(mime)) return 'image';
  if (/^video\/(mp4|webm|ogg|quicktime)$/.test(mime)) return 'video';
  if (/^audio\/(mpeg|mp3|ogg|wav|x-wav|webm|aac|mp4|x-m4a|flac|opus)$/.test(mime)) return 'audio';
  return 'file';
}
function fileInUse(id) {
  if (q.fileRefs.get(id)) return true;
  for (const th of DM.values()) if (th.msgs.some((m) => m.att && m.att.id === id)) return true;
  for (const r of rooms.values()) if (r.msgs.some((m) => m.att && m.att.id === id)) return true;
  return false;
}
function maybeDeleteFile(id) {
  if (fileInUse(id)) return;
  q.delFile.run(id);
  fs.rm(path.join(UPLOADS, id), { force: true }, () => {});
}
const attOf = (id) => (id ? q.selFile.get(id) || null : null);
const attPublic = (a) => (a ? { id: a.id, name: a.name, mime: a.mime, kind: a.kind, size: a.size } : null);

// ---------------------------------------------------------------- message stores
function hydrate(r) {
  let replyTo = null;
  if (r.reply_to) {
    const p = q.selMsg.get(r.reply_to);
    replyTo = p ? { id: p.id, name: p.name, text: snippet(p.text), att: !!p.file_id } : { id: r.reply_to, deleted: true };
  }
  const reactions = {};
  for (const x of q.selReacts.all(r.id)) (reactions[x.emoji] ||= []).push(x.name);
  return {
    id: r.id, uid: r.uid, name: r.name, text: r.text, ts: r.ts, edited: !!r.edited,
    replyTo, fwd: r.fwd, att: attPublic(attOf(r.file_id)), mentions: JSON.parse(r.mentions),
    reactions, av: avVer.get(r.uid) || 0,
  };
}

const mainStore = {
  add(u, { text, replyTo, fwd, fileId, mentions }) {
    const res = q.insMsg.run(u.uid, u.name, text, Date.now(), replyTo || null, fwd || null, fileId || null, JSON.stringify(mentions || []));
    const id = Number(res.lastInsertRowid);
    if (id % 50 === 0) pruneMain();
    return hydrate(q.selMsg.get(id));
  },
  get(id) { const r = q.selMsg.get(id); return r ? hydrate(r) : null; },
  edit(id, text, mentions) { q.updMsg.run(text, JSON.stringify(mentions || []), id); return hydrate(q.selMsg.get(id)); },
  del(id) {
    const r = q.selMsg.get(id);
    if (!r) return;
    q.delMsg.run(id);
    q.delReactsOf.run(id);
    if (r.file_id) maybeDeleteFile(r.file_id);
  },
  react(id, emoji, u) {
    if (!q.selMsg.get(id)) return null;
    if (q.selReact.get(id, emoji, u.uid)) q.delReact.run(id, emoji, u.uid);
    else {
      const distinct = q.countEmoji.get(id).c;
      const exists = q.selReacts.all(id).some((x) => x.emoji === emoji);
      if (distinct < 12 || exists) q.insReact.run(id, emoji, u.uid, u.name);
    }
    return hydrate(q.selMsg.get(id)).reactions;
  },
  recent(n) { return q.recent.all(n).reverse().map(hydrate); },
  touch() {},
};

function pruneMain() {
  const max = db.prepare('SELECT MAX(id) m FROM messages').get().m || 0;
  const cutoff = max - HISTORY_KEEP;
  if (cutoff <= 0) return;
  const old = db.prepare('SELECT file_id FROM messages WHERE id<=? AND file_id IS NOT NULL').all(cutoff);
  db.prepare('DELETE FROM messages WHERE id<=?').run(cutoff);
  db.prepare('DELETE FROM reactions WHERE msg_id<=?').run(cutoff);
  for (const o of old) maybeDeleteFile(o.file_id);
}

class Thread {
  constructor(a, b) { this.a = a; this.b = b; this.msgs = []; this.next = 1; }
  add(u, { text, replyTo, fwd, fileId, mentions }) {
    const p = replyTo ? this.get(replyTo) : null;
    const m = {
      id: this.next++, uid: u.uid, name: u.name, text, ts: Date.now(), edited: false,
      replyTo: replyTo ? (p ? { id: p.id, name: p.name, text: snippet(p.text), att: !!p.att } : { id: replyTo, deleted: true }) : null,
      fwd: fwd || null, att: attPublic(attOf(fileId)),
      mentions: Array.isArray(mentions) ? mentions.slice() : [],
      reactions: {}, av: avVer.get(u.uid) || 0,
    };
    this.msgs.push(m);
    if (this.msgs.length > 300) this.msgs.shift();
    return m;
  }
  get(id) { return this.msgs.find((m) => m.id === id) || null; }
  edit(id, text, mentions) {
    const m = this.get(id);
    if (!m) return null;
    m.text = text;
    m.edited = true;
    if (Array.isArray(mentions)) m.mentions = mentions.slice();
    return m;
  }
  del(id) {
    const i = this.msgs.findIndex((m) => m.id === id);
    if (i < 0) return;
    const [m] = this.msgs.splice(i, 1);
    if (m.att) maybeDeleteFile(m.att.id);
  }
  react(id, emoji, u) {
    const m = this.get(id);
    if (!m) return null;
    const arr = m.reactions[emoji] || (m.reactions[emoji] = []);
    const i = arr.indexOf(u.name);
    if (i >= 0) arr.splice(i, 1); else arr.push(u.name);
    if (!arr.length) delete m.reactions[emoji];
    return m.reactions;
  }
  touch() {}
}

class Room extends Thread {
  constructor(id, name, ownerUid, ownerName) {
    super();
    this.id = id;
    this.name = name;
    this.owner = ownerUid;
    this.members = new Map([[ownerUid, ownerName]]);
    this.lastActive = Date.now();
  }
  touch() { this.lastActive = Date.now(); }
}

const roomPayload = (r) => ({
  id: r.id,
  name: r.name,
  owner: r.owner,
  members: [...r.members].map(([uid, name]) => ({ uid, name })),
  msgs: r.msgs.slice(-HISTORY_SEND),
});
const roomOf = (u, id) => {
  const r = rooms.get(String(id || ''));
  return r && r.members.has(u.uid) ? r : null;
};
const roomMembersEvent = (r) => ({
  type: 'room_members',
  room: r.id,
  name: r.name,
  owner: r.owner,
  members: [...r.members].map(([uid, name]) => ({ uid, name })),
});
const sendRoomMembers = (r) => {
  const ev = roomMembersEvent(r);
  for (const uid of r.members.keys()) {
    const x = users.get(uid);
    if (x) send(x.ws, ev);
  }
};
const convAllowsMentions = (c) => c === 'main' || (typeof c === 'string' && c.startsWith('room:'));

const dmKey = (a, b) => (a < b ? `${a}:${b}` : `${b}:${a}`);

// ---------------------------------------------------------------- rooms: presence
// A room is "alone for you" when no other *online* member is present.
// Offline members still count as members — they just don't keep the room alive.
const onlineMembers = (room) => [...room.members.keys()].filter((uid) => users.has(uid));
const aloneIn = (room, uid) => onlineMembers(room).every((m) => m === uid);

function closeRoomFor(room, ws, extra) {
  rooms.delete(room.id);
  for (const msg of room.msgs) if (msg.att) maybeDeleteFile(msg.att.id);
  if (ws) send(ws, { type: 'room_closed', room: room.id, ...(extra || {}) });
}

// If exactly one member is still online, close the room for them.
// Returns true if the room was closed.
function closeIfAlone(room) {
  const online = onlineMembers(room);
  if (online.length !== 1) return false;
  const remaining = users.get(online[0]);
  if (!remaining) return false;
  closeRoomFor(room, remaining.ws, { alone: true });
  return true;
}

// ---------------------------------------------------------------- routing
function route(u, conv) {
  if (conv === 'main') return { store: mainStore, targets: [...users.values()].map((x) => [x, 'main']) };

  if (typeof conv === 'string' && conv.startsWith('room:')) {
    const id = conv.slice(5);
    const room = rooms.get(id);
    if (!room || !room.members.has(u.uid)) return null;
    const targets = [];
    for (const uid of room.members.keys()) {
      const x = users.get(uid);
      if (x) targets.push([x, conv]);
    }
    return { store: room, targets };
  }

  const peer = typeof conv === 'string' ? users.get(conv) : null;
  if (!peer || peer === u) return null;
  const key = dmKey(u.uid, peer.uid);
  let th = DM.get(key);
  if (!th) { th = new Thread(u.uid, peer.uid); DM.set(key, th); }
  return { store: th, targets: [[u, peer.uid], [peer, u.uid]] };
}
const emit = (targets, type, extra) => { for (const [x, conv] of targets) send(x.ws, { type, conv, ...extra }); };

// ---------------------------------------------------------------- users
const userList = () =>
  [...users.values()].map((x) => ({ uid: x.uid, name: x.name, av: avVer.get(x.uid) || 0 }))
    .sort((a, b) => a.name.localeCompare(b.name));
function broadcastUsers() {
  const list = userList();
  for (const x of users.values()) send(x.ws, { type: 'users', users: list });
}
function adminState() {
  q.expireBans.run(Date.now());
  return {
    type: 'admin_state', slow: settings.slow,
    users: [...users.values()].map((x) => ({ uid: x.uid, name: x.name, ip: x.ip, muted: muteLeft(x.uid), admin: x.isAdmin })),
    bans: q.allBans.all(),
  };
}
function pushAdmin() {
  const st = adminState();
  for (const x of users.values()) if (x.isAdmin) send(x.ws, st);
}
function nameTaken(name, uid) {
  const lc = name.toLowerCase();
  if (RESERVED.has(lc)) return true;
  for (const x of users.values()) if (x.uid !== uid && x.name.toLowerCase() === lc) return true;
  return false;
}
function pickName(wanted, uid) {
  const rnd = () => crypto.randomInt(100, 1000);
  let base = NAME_RE.test(wanted) ? wanted : `anon-${crypto.randomInt(1000, 10000)}`;
  let name = base;
  while (nameTaken(name, uid)) name = `${base.slice(0, 16)}-${rnd()}`;
  return name;
}
function findMentions(text) {
  const out = new Set();
  for (const m of text.matchAll(/@([\p{L}\p{N}_](?:[\p{L}\p{N}_.-]{0,18})[\p{L}\p{N}_])/gu)) {
    const lc = m[1].toLowerCase();
    for (const x of users.values()) if (x.name.toLowerCase() === lc) out.add(x.name);
  }
  return [...out];
}

function dropUser(u) {
  if (u.dropped) return;
  u.dropped = true;
  if (users.get(u.uid) === u) users.delete(u.uid);

  for (const [key, th] of [...DM]) {
    if (th.a !== u.uid && th.b !== u.uid) continue;
    DM.delete(key);
    const other = users.get(th.a === u.uid ? th.b : th.a);
    if (other) send(other.ws, { type: 'dm_closed', peer: u.uid });
    for (const m of th.msgs) if (m.att) maybeDeleteFile(m.att.id);
  }

  // If the departure leaves exactly one member online in a room, close it.
  for (const room of [...rooms.values()]) {
    if (!room.members.has(u.uid)) continue;
    closeIfAlone(room);
  }

  broadcastUsers();
  pushAdmin();
}

// ---------------------------------------------------------------- http
const STATIC = {
  '/': ['index.html', 'text/html; charset=utf-8'],
  '/index.html': ['index.html', 'text/html; charset=utf-8'],
  '/app.js': ['app.js', 'text/javascript; charset=utf-8'],
  '/style.css': ['style.css', 'text/css; charset=utf-8'],
};
const PAGE_CSP = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data: blob:; " +
  "media-src 'self' blob:; connect-src 'self' ws: wss:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'";

const json = (res, code, obj, extra = {}) => {
  res.writeHead(code, { 'Content-Type': 'application/json', ...extra });
  res.end(JSON.stringify(obj));
};
const notFound = (res) => { res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('Not found'); };

function userFromReq(req) {
  const t = String(req.headers['x-token'] || '');
  if (!TOKEN_RE.test(t)) return null;
  return users.get(uidOf(t)) || null;
}

function serveStatic(req, res, p) {
  const [file, type] = STATIC[p];
  fs.readFile(path.join(PUBLIC_DIR, file), (err, buf) => {
    if (err) return notFound(res);
    res.writeHead(200, {
      'Content-Type': type, 'Cache-Control': 'no-cache', 'X-Content-Type-Options': 'nosniff',
      'Referrer-Policy': 'no-referrer', 'Content-Security-Policy': PAGE_CSP,
    });
    res.end(req.method === 'HEAD' ? undefined : buf);
  });
}

function serveFile(req, res, id) {
  if (!/^[a-f0-9]{32}$/.test(id)) return notFound(res);
  const row = q.selFile.get(id);
  if (!row) return notFound(res);
  const file = path.join(UPLOADS, id);
  let st;
  try { st = fs.statSync(file); } catch { return notFound(res); }
  const inline = row.kind !== 'file';
  const fname = encodeURIComponent(row.name).replace(/['()*]/g, (c) => '%' + c.charCodeAt(0).toString(16));
  const headers = {
    'Content-Type': inline ? row.mime : 'application/octet-stream',
    'Content-Disposition': `${inline ? 'inline' : 'attachment'}; filename*=UTF-8''${fname}`,
    'X-Content-Type-Options': 'nosniff',
    'Content-Security-Policy': "sandbox; default-src 'none'",
    'Cache-Control': 'private, max-age=3600',
    'Accept-Ranges': 'bytes',
  };
  let start = 0, end = st.size - 1, status = 200;
  const rg = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range || '');
  if (rg) {
    if (rg[1] === '' && rg[2] !== '') start = Math.max(0, st.size - Number(rg[2]));
    else {
      if (rg[1] !== '') start = Number(rg[1]);
      if (rg[2] !== '') end = Math.min(end, Number(rg[2]));
    }
    if (start > end || start >= st.size) { res.writeHead(416, { 'Content-Range': `bytes */${st.size}` }); return res.end(); }
    status = 206;
    headers['Content-Range'] = `bytes ${start}-${end}/${st.size}`;
  }
  headers['Content-Length'] = end - start + 1;
  res.writeHead(status, headers);
  if (req.method === 'HEAD') return res.end();
  fs.createReadStream(file, { start, end }).on('error', () => res.destroy()).pipe(res);
}

function serveAvatar(res, uid) {
  if (!/^[a-f0-9]{16}$/.test(uid)) return notFound(res);
  const a = q.getAvatar.get(uid);
  if (!a) return notFound(res);
  res.writeHead(200, {
    'Content-Type': a.mime, 'X-Content-Type-Options': 'nosniff',
    'Content-Security-Policy': "sandbox; default-src 'none'",
    'Cache-Control': 'public, max-age=31536000, immutable',
  });
  res.end(Buffer.from(a.data));
}

async function handleUpload(req, res, url) {
  const u = userFromReq(req);
  if (!u) return json(res, 401, { error: 'Connect to the chat first.' });
  if (muteLeft(u.uid)) return json(res, 403, { error: 'You are muted.' });
  const len = Number(req.headers['content-length']);
  if (!len) return json(res, 411, { error: 'Missing file size.' });
  if (len > MAX_UPLOAD) return json(res, 413, { error: 'File is larger than 20 MB.' }, { Connection: 'close' });
  if (q.storage.get().s + len > MAX_STORAGE) return json(res, 507, { error: 'Server storage is full.' });
  const now = Date.now();
  u.uploads = (u.uploads || []).filter((t) => now - t < 60000);
  if (u.uploads.length >= 10) return json(res, 429, { error: 'Too many uploads. Wait a minute.' });
  u.uploads.push(now);

  const id = crypto.randomBytes(16).toString('hex');
  const dest = path.join(UPLOADS, id);
  let n = 0;
  const limiter = new Transform({
    transform(chunk, _enc, cb) {
      n += chunk.length;
      n > MAX_UPLOAD ? cb(new Error('too large')) : cb(null, chunk);
    },
  });
  try {
    await pipeline(req, limiter, fs.createWriteStream(dest, { flags: 'wx' }));
  } catch {
    fs.rm(dest, { force: true }, () => {});
    if (!res.headersSent) json(res, 413, { error: 'Upload failed or file too large.' }, { Connection: 'close' });
    return;
  }
  let name = (url.searchParams.get('name') || 'file').replace(/[\\/\u0000-\u001f"]/g, '_').trim().slice(0, 120) || 'file';
  let mime = String(req.headers['content-type'] || '').split(';')[0].trim().toLowerCase();
  if (!/^[a-z0-9.+-]+\/[a-z0-9.+-]+$/.test(mime)) mime = 'application/octet-stream';
  const kind = kindOf(mime);
  q.insFile.run(id, u.uid, name, mime, kind, n, Date.now());
  json(res, 200, { id, name, mime, kind, size: n });
}

async function readBody(req, limit) {
  const chunks = [];
  let n = 0;
  for await (const c of req) {
    n += c.length;
    if (n > limit) throw new Error('too large');
    chunks.push(c);
  }
  return Buffer.concat(chunks);
}

async function handleAvatar(req, res) {
  const u = userFromReq(req);
  if (!u) return json(res, 401, { error: 'Connect to the chat first.' });
  if (req.method === 'DELETE') {
    q.delAvatar.run(u.uid);
    avVer.delete(u.uid);
  } else {
    if (Number(req.headers['content-length']) > MAX_AVATAR) return json(res, 413, { error: 'Picture is too large.' }, { Connection: 'close' });
    let body;
    try { body = await readBody(req, MAX_AVATAR); } catch { return json(res, 413, { error: 'Picture is too large.' }, { Connection: 'close' }); }
    let mime = null;
    if (body.length > 12) {
      if (body[0] === 0xff && body[1] === 0xd8 && body[2] === 0xff) mime = 'image/jpeg';
      else if (body.slice(0, 4).toString('hex') === '89504e47') mime = 'image/png';
      else if (body.slice(0, 4).toString() === 'RIFF' && body.slice(8, 12).toString() === 'WEBP') mime = 'image/webp';
    }
    if (!mime) return json(res, 400, { error: 'Use a JPEG, PNG or WebP picture.' });
    const ver = Date.now();
    q.putAvatar.run(u.uid, mime, body, ver);
    avVer.set(u.uid, ver);
  }
  const av = avVer.get(u.uid) || 0;
  for (const x of users.values()) send(x.ws, { type: 'avatar', uid: u.uid, av });
  broadcastUsers();
  json(res, 200, { av });
}

const server = http.createServer(async (req, res) => {
  try {
    if (isBanned(ipOf(req))) { res.writeHead(403, { 'Content-Type': 'text/plain' }); return res.end('Blocked'); }
    const url = new URL(req.url, 'http://local');
    const p = url.pathname;
    const read = req.method === 'GET' || req.method === 'HEAD';
    if (read && STATIC[p]) return serveStatic(req, res, p);
    if (read && p.startsWith('/files/')) return serveFile(req, res, p.slice(7));
    if (read && p.startsWith('/avatar/')) return serveAvatar(res, p.slice(8));
    if (read && p === '/healthz') { res.writeHead(200); return res.end('ok'); }
    if (req.method === 'POST' && p === '/upload') return await handleUpload(req, res, url);
    if ((req.method === 'POST' || req.method === 'DELETE') && p === '/avatar') return await handleAvatar(req, res);
    notFound(res);
  } catch (e) {
    console.error(e);
    if (!res.headersSent) res.writeHead(500);
    res.end();
  }
});

// ---------------------------------------------------------------- websocket
const wss = new WebSocketServer({
  server, path: '/ws', maxPayload: 16 * 1024,
  verifyClient: ({ origin, req }) => {
    if (!origin) return true;
    try { return new URL(origin).host === req.headers.host; } catch { return false; }
  },
});

function take(u) {
  const now = Date.now();
  u.tokens = Math.min(10, u.tokens + ((now - u.last) / 1000) * 2);
  u.last = now;
  if (u.tokens < 1) return false;
  u.tokens--;
  return true;
}
const err = (u, message) => send(u.ws, { type: 'error', message });

function hello(ws, m) {
  if (ws.user) return;
  const token = String(m.token || '');
  if (!TOKEN_RE.test(token)) return ws.close(4004, 'bad token');
  const uid = uidOf(token);
  const old = users.get(uid);
  if (old) { dropUser(old); old.ws.close(4000, 'replaced'); }
  const u = {
    ws, uid, ip: ws.ip, name: pickName(String(m.name || ''), uid),
    isAdmin: typeof m.adminToken === 'string' && adminTokens.has(m.adminToken),
    tokens: 10, last: Date.now(), lastSend: 0, uploads: [], dropped: false,
  };
  ws.user = u;
  users.set(uid, u);

  const myRooms = [];
  const roomsToNotify = [];
  const roomsToClose = [];
  for (const room of rooms.values()) {
    if (!room.members.has(uid)) continue;
    const oldName = room.members.get(uid);
    room.members.set(uid, u.name);
    room.touch();
    if (aloneIn(room, uid)) {
      roomsToClose.push(room);
    } else {
      myRooms.push(roomPayload(room));
      if (oldName !== u.name) roomsToNotify.push(room);
    }
  }
  // If everyone else in the room is offline, discard it silently.
  for (const room of roomsToClose) closeRoomFor(room, null);

  send(ws, {
    type: 'welcome', me: { uid, name: u.name, admin: u.isAdmin }, slow: settings.slow,
    users: userList(), history: mainStore.recent(HISTORY_SEND), rooms: myRooms,
  });
  broadcastUsers();
  pushAdmin();

  for (const room of roomsToNotify) sendRoomMembers(room);
}

function handle(ws, m) {
  if (m.type === 'hello') return hello(ws, m);
  const u = ws.user;
  if (!u || u.dropped) return;
  if (!take(u)) return err(u, 'Slow down a little.');

  switch (m.type) {
    case 'send': {
      if (muteLeft(u.uid)) return err(u, 'You are muted.');
      const r = route(u, m.conv);
      if (!r) {
        if (typeof m.conv === 'string' && m.conv.startsWith('room:')) return err(u, 'You are no longer in that room.');
        return err(u, 'That person is offline.');
      }
      if (!u.isAdmin && settings.slow && Date.now() - u.lastSend < settings.slow * 1000) {
        return err(u, `Slow mode is on: one message every ${settings.slow}s.`);
      }
      const text = cleanText(m.text);
      let fileId = null;
      if (m.fileId) {
        const f = q.selFile.get(String(m.fileId));
        if (!f || f.uid !== u.uid) return err(u, 'Upload not found.');
        fileId = f.id;
      }
      if (!text && !fileId) return;
      let replyTo = null;
      if (m.replyTo != null) { const p = r.store.get(Number(m.replyTo)); if (p) replyTo = p.id; }
      u.lastSend = Date.now();
      const msg = r.store.add(u, {
        text, replyTo, fileId,
        mentions: convAllowsMentions(m.conv) ? findMentions(text) : [],
      });
      r.store.touch();
      emit(r.targets, 'message', { message: msg });
      break;
    }
    case 'edit': {
      if (muteLeft(u.uid)) return err(u, 'You are muted.');
      const r = route(u, m.conv);
      if (!r) return err(u, 'That conversation is unavailable.');
      const msg = r.store.get(Number(m.id));
      if (!msg || msg.uid !== u.uid) return err(u, 'You can only edit your own messages.');
      const text = cleanText(m.text);
      if (!text && !msg.att) return err(u, 'A message cannot be empty.');
      const mentions = convAllowsMentions(m.conv) ? findMentions(text) : [];
      const upd = r.store.edit(msg.id, text, mentions);
      if (!upd) return;
      emit(r.targets, 'edit', { id: upd.id, text: upd.text, mentions: upd.mentions });
      break;
    }
    case 'delete': {
      const r = route(u, m.conv);
      if (!r) return;
      const msg = r.store.get(Number(m.id));
      if (!msg) return;
      const isRoomOwner = typeof m.conv === 'string' && m.conv.startsWith('room:')
        && rooms.get(m.conv.slice(5))?.owner === u.uid;
      if (msg.uid !== u.uid && !(u.isAdmin && m.conv === 'main') && !isRoomOwner) {
        return err(u, 'You can only delete your own messages.');
      }
      r.store.del(msg.id);
      emit(r.targets, 'delete', { id: msg.id });
      break;
    }
    case 'react': {
      if (muteLeft(u.uid)) return err(u, 'You are muted.');
      if (!validEmoji(m.emoji)) return;
      const r = route(u, m.conv);
      if (!r) return;
      const reactions = r.store.react(Number(m.id), m.emoji, u);
      if (reactions) emit(r.targets, 'reactions', { id: Number(m.id), reactions });
      break;
    }
    case 'forward': {
      if (muteLeft(u.uid)) return err(u, 'You are muted.');
      const src = route(u, m.from);
      const dst = route(u, m.to);
      if (!src || !dst) return err(u, 'That conversation is unavailable.');
      const orig = src.store.get(Number(m.id));
      if (!orig) return err(u, 'Message not found.');
      const msg = dst.store.add(u, { text: orig.text, fwd: orig.fwd || orig.name, fileId: orig.att && orig.att.id, mentions: [] });
      dst.store.touch();
      emit(dst.targets, 'message', { message: msg });
      break;
    }
    case 'rename': {
      const name = String(m.name || '').trim();
      if (!NAME_RE.test(name)) return err(u, 'Names are 2–20 letters, numbers, _ . or - with no spaces.');
      if (nameTaken(name, u.uid)) return err(u, 'Someone online already uses that name.');
      u.name = name;
      for (const room of rooms.values()) {
        if (!room.members.has(u.uid)) continue;
        room.members.set(u.uid, name);
        sendRoomMembers(room);
      }
      send(ws, { type: 'renamed', name });
      broadcastUsers();
      pushAdmin();
      break;
    }
    case 'room_create': {
      const name = cleanText(m.name).slice(0, 40).trim() || 'Private room';
      const invited = Array.isArray(m.members) ? m.members.slice(0, 20) : [];
      let id;
      do { id = crypto.randomBytes(8).toString('hex'); } while (rooms.has(id));
      const room = new Room(id, name, u.uid, u.name);
      for (const uid of invited) {
        if (typeof uid !== 'string' || uid === u.uid) continue;
        const x = users.get(uid);
        if (x) room.members.set(uid, x.name);
      }
      // A room with only you in it would be closed on the next presence change anyway.
      if (room.members.size < 2) return err(u, 'Invite at least one online person.');
      rooms.set(id, room);
      const payload = roomPayload(room);
      for (const uid of room.members.keys()) {
        const x = users.get(uid);
        if (x) send(x.ws, { type: 'room_state', room: payload });
      }
      break;
    }
    case 'room_add': {
      const room = roomOf(u, m.room);
      if (!room) return err(u, 'Room not found.');
      const uid = String(m.uid || '');
      const peer = users.get(uid);
      if (!peer) return err(u, 'That person is offline.');
      if (room.members.has(uid)) return;
      room.members.set(uid, peer.name);
      room.touch();
      send(peer.ws, { type: 'room_state', room: roomPayload(room) });
      sendRoomMembers(room);
      break;
    }
    case 'room_leave': {
      const room = roomOf(u, m.room);
      if (!room) return;
      room.members.delete(u.uid);
      send(u.ws, { type: 'room_closed', room: room.id });
      if (room.members.size === 0) {
        closeRoomFor(room, null);
        break;
      }
      if (room.owner === u.uid) room.owner = [...room.members.keys()][0];
      // If the departure leaves only one person online, close the room for them.
      if (closeIfAlone(room)) break;
      sendRoomMembers(room);
      break;
    }
    case 'room_kick': {
      const room = roomOf(u, m.room);
      if (!room) return;
      if (room.owner !== u.uid) return err(u, 'Only the room owner can remove people.');
      const uid = String(m.uid || '');
      if (uid === room.owner) return err(u, 'You cannot remove yourself — use Leave.');
      if (!room.members.has(uid)) return;
      room.members.delete(uid);
      const target = users.get(uid);
      if (target) send(target.ws, { type: 'room_closed', room: room.id });
      if (room.members.size === 0) {
        closeRoomFor(room, null);
        break;
      }
      if (closeIfAlone(room)) break;
      sendRoomMembers(room);
      break;
    }
    case 'room_delete': {
      const room = roomOf(u, m.room);
      if (!room) return;
      if (room.owner !== u.uid) return err(u, 'Only the room owner can delete it.');
      rooms.delete(room.id);
      for (const msg of room.msgs) if (msg.att) maybeDeleteFile(msg.att.id);
      const ev = { type: 'room_closed', room: room.id, deleted: true };
      for (const uid of room.members.keys()) {
        const x = users.get(uid);
        if (x) send(x.ws, ev);
      }
      break;
    }
    case 'admin_login': {
      const att = adminAttempts.get(u.ip) || { n: 0, until: 0 };
      if (!ADMIN_PASSWORD) return err(u, 'Admin is not enabled on this server.');
      if (Date.now() < att.until) return err(u, 'Too many attempts. Try again in a few minutes.');
      const a = Buffer.from(sha(String(m.password || '')), 'hex');
      const b = Buffer.from(sha(ADMIN_PASSWORD), 'hex');
      if (crypto.timingSafeEqual(a, b)) {
        adminAttempts.delete(u.ip);
        const t = crypto.randomBytes(24).toString('base64url');
        adminTokens.add(t);
        u.isAdmin = true;
        send(ws, { type: 'admin_ok', token: t });
        pushAdmin();
      } else {
        att.n++;
        if (att.n >= 5) { att.n = 0; att.until = Date.now() + 10 * 60000; }
        adminAttempts.set(u.ip, att);
        err(u, 'Wrong password.');
      }
      break;
    }
    default:
      if (m.type.startsWith('admin_')) return handleAdmin(u, m);
  }
}

function handleAdmin(u, m) {
  if (!u.isAdmin) return err(u, 'Admins only.');
  const target = m.uid ? users.get(String(m.uid)) : null;
  switch (m.type) {
    case 'admin_state': return send(u.ws, adminState());
    case 'admin_kick':
      if (!target || target === u) return;
      target.ws.close(4001, 'kicked');
      break;
    case 'admin_mute': {
      if (!target || target === u) return;
      const mins = Math.min(1440, Math.max(0, Number(m.minutes) || 0));
      if (mins) {
        muted.set(target.uid, Date.now() + mins * 60000);
        send(target.ws, { type: 'system', text: `An admin muted you for ${mins} minutes.` });
      } else {
        muted.delete(target.uid);
        send(target.ws, { type: 'system', text: 'You were unmuted.' });
      }
      pushAdmin();
      break;
    }
    case 'admin_ban': {
      const ip = target ? target.ip : normIp(String(m.ip || '').trim());
      if (!ip || ip.length > 64 || !/^[0-9a-fA-F:./]+$/.test(ip)) return err(u, 'That is not a valid IP address.');
      if (ip === u.ip) return err(u, 'That is your own IP address.');
      const mins = Math.max(0, Number(m.minutes) || 0);
      q.putBan.run(ip, String(m.reason || '').slice(0, 100), Date.now(), mins ? Date.now() + mins * 60000 : null);
      for (const x of [...users.values()]) if (x.ip === ip) x.ws.close(4003, 'banned');
      pushAdmin();
      break;
    }
    case 'admin_unban':
      q.delBan.run(normIp(String(m.ip || '')));
      pushAdmin();
      break;
    case 'admin_slow':
      settings.slow = Math.min(300, Math.max(0, Math.floor(Number(m.seconds) || 0)));
      for (const x of users.values()) send(x.ws, { type: 'slow', seconds: settings.slow });
      pushAdmin();
      break;
    case 'admin_announce': {
      const text = cleanText(m.text);
      if (text) for (const x of users.values()) send(x.ws, { type: 'system', text: `Announcement: ${text}` });
      break;
    }
    case 'admin_clear': {
      const files = db.prepare('SELECT file_id FROM messages WHERE file_id IS NOT NULL').all();
      db.exec('DELETE FROM reactions; DELETE FROM messages;');
      for (const f of files) maybeDeleteFile(f.file_id);
      for (const x of users.values()) send(x.ws, { type: 'cleared', conv: 'main' });
      break;
    }
  }
}

wss.on('connection', (ws, req) => {
  ws.ip = ipOf(req);
  if (isBanned(ws.ip)) return ws.close(4003, 'banned');
  const n = (ipConns.get(ws.ip) || 0) + 1;
  if (n > MAX_CONN_PER_IP) return ws.close(1008, 'Too many connections');
  ipConns.set(ws.ip, n);

  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  const helloTimer = setTimeout(() => { if (!ws.user) ws.close(4005, 'no hello'); }, 5000);

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw.toString()); } catch { return; }
    if (!m || typeof m.type !== 'string') return;
    try { handle(ws, m); } catch (e) { console.error('handler error:', e); }
  });
  ws.on('close', () => {
    clearTimeout(helloTimer);
    const left = (ipConns.get(ws.ip) || 1) - 1;
    if (left <= 0) ipConns.delete(ws.ip); else ipConns.set(ws.ip, left);
    if (ws.user) dropUser(ws.user);
  });
  ws.on('error', () => ws.terminate());
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

setInterval(() => {
  for (const f of q.oldFiles.all(Date.now() - 3600 * 1000)) maybeDeleteFile(f.id);
  q.expireBans.run(Date.now());
  const now = Date.now();
  for (const [id, room] of [...rooms]) {
    const anyOnline = [...room.members.keys()].some((uid) => users.has(uid));
    if (!anyOnline && now - room.lastActive > ROOM_GRACE) {
      rooms.delete(id);
      for (const msg of room.msgs) if (msg.att) maybeDeleteFile(msg.att.id);
    }
  }
}, 10 * 60000);

server.listen(PORT, HOST, () => {
  console.log(`Chat running on http://${HOST}:${PORT}`);
  if (!ADMIN_PASSWORD) console.log('Admin panel is disabled. Start with ADMIN_PASSWORD=yourpassword to enable it.');
});
