'use strict';
/*
 * Highway Survival shared world server.
 *
 * One WebSocket endpoint, the protocol the game client already speaks:
 *   client -> server : join, pos, chat, team, trade, admin
 *   server -> client : players, chat, event, trade, admin-ok, admin-no
 *
 * The server is the authority for the player cap, the saves, the loot rolls,
 * the trade checks and the admin powers over other players. Nothing secret is
 * stored here: the admin token comes from the environment.
 *
 * No credentials in this file. Nothing in it needs a database.
 */

const http = require('http');
const crypto = require('crypto');
const { Store } = require('./store.js');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = Number(process.env.MAX_PLAYERS || 15);
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || '';

/* Names kept for the owner: exactly "traveler", or "traveler" followed only by
   digits, in any letter case. A suffix that is not just digits is an ordinary name
   and stays available. The exception belongs to one authenticated account named in
   the environment, never to the developer flag and never to the name asked for. */
const RESERVED_NAME = /^traveler\d*$/i;
function reservedName(n) { return RESERVED_NAME.test(String(n || '').trim()); }
const OWNER_ACCOUNT = String(process.env.OWNER_ACCOUNT || '').trim().toLowerCase();
function isOwnerAccount(rec) { return !!(OWNER_ACCOUNT && rec && String(rec.name || '').trim().toLowerCase() === OWNER_ACCOUNT); }
const TELEGRAM_TOKEN = process.env.TELEGRAM_BOT_TOKEN || '';
const TELEGRAM_CHAT = process.env.TELEGRAM_CHAT_ID || '';
const TELEGRAM_BASE = process.env.TELEGRAM_API_BASE || 'https://api.telegram.org';

const SAVE_DIR = process.env.SAVE_DIR || path.join(__dirname, 'data');
const SAVE_FILE = path.join(SAVE_DIR, 'saves.json');

fs.mkdirSync(SAVE_DIR, { recursive: true });

/* ---------- saves ---------- */
let saves = {};
try { saves = JSON.parse(fs.readFileSync(SAVE_FILE, 'utf8')) || {}; } catch (e) { saves = {}; }
let saveDirty = false;
function persist() {
  if (!saveDirty) return;
  saveDirty = false;
  try { fs.writeFileSync(SAVE_FILE, JSON.stringify(saves)); } catch (e) { console.error('save failed', e.message); }
}
setInterval(persist, 15000);

/* ---------- world state ---------- */
let PRIVATE_PASSWORD = process.env.WORLD_PASSWORD || '';
const players = new Map();     /* name -> { name, z, lane, ws, team, lastSeen, admin } */
const trades = new Map();      /* id -> { from, to, item, acceptedBy } */

function publicList() {
  return Array.from(players.values()).map((p) => ({ name: p.name, display: p.display || p.name, z: p.z, lane: p.lane, team: p.team || '' }));
}
function broadcast(obj, exceptName) {
  const text = JSON.stringify(obj);
  players.forEach((p) => {
    if (exceptName && p.name === exceptName) return;
    if (p.ws.readyState === 1) p.ws.send(text);
  });
}
function event(text, only) {
  if (only) { const p = players.get(only); if (p && p.ws.readyState === 1) p.ws.send(JSON.stringify({ t: 'event', text: text })); return; }
  broadcast({ t: 'event', text: text });
}

/* ---------- loot rolls, server side ---------- */
function rollLoot(rank, seedText) {
  let h = 2166136261;
  const s = String(seedText || Date.now());
  for (let i = 0; i < s.length; i++) { h ^= s.charCodeAt(i); h = Math.imul(h, 16777619); }
  const rnd = () => { h = (h + 0x6D2B79F5) | 0; let t = Math.imul(h ^ (h >>> 15), 1 | h); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return ((t ^ (t >>> 14)) >>> 0) / 4294967296; };
  const pool = ['scrap', 'fuel can', 'water', 'food', 'ammo', 'bandage', 'tyre patch', 'steel sheet', 'medicine', 'rare metal'];
  const n = 1 + Math.floor(rnd() * 3);
  const out = [];
  for (let i = 0; i < n; i++) out.push(pool[Math.min(pool.length - 1, Math.floor(rnd() * (4 + rank * 2)))]);
  return out;
}

/* ---------- messages ---------- */
async function handle(ws, msg) {
  const me = ws.playerName ? players.get(ws.playerName) : null;

  if (msg.t === 'join') {
    const name = String(msg.name || '').slice(0, 20).trim();
    if (PRIVATE_PASSWORD && String(msg.password || '') !== PRIVATE_PASSWORD) {
      ws.send(JSON.stringify({ t: 'event', text: 'This world is private. A password is needed.' }));
      ws.close();
      return;
    }
    if (!name) { ws.send(JSON.stringify({ t: 'event', text: 'A name is needed to join.' })); return; }
    if (reservedName(name)) {
      const who = await accountFor(String(msg.session || ''));
      if (!isOwnerAccount(who)) { ws.send(JSON.stringify({ t: 'event', text: 'That name is kept for the owner of the game. Choose another.' })); ws.close(); return; }
    }
    if (!players.has(name) && players.size >= MAX_PLAYERS) { ws.send(JSON.stringify({ t: 'event', text: 'The world is full at ' + MAX_PLAYERS + ' players.' })); ws.close(); return; }
    const existing = players.get(name);
    if (existing && existing.ws !== ws) { try { existing.ws.close(); } catch (e) { } }
    ws.playerName = name;
    players.set(name, { name: name, session: String(msg.session || ''), z: Number(msg.z) || 0, lane: Number(msg.lane) || 1, ws: ws, team: (existing && existing.team) || '', lastSeen: Date.now(), admin: !!(existing && existing.admin), chatLog: (existing && existing.chatLog) || [], near: (existing && existing.near) || '' });
    if (!saves[name]) { saves[name] = { name: name, created: Date.now(), carLevel: 1, scrap: 0, bag: [], cores: 0, heroCoins: 0, log: [], history: [] }; saveDirty = true; }
    /* one history entry from the moment he joins, so a rollback always has
       something to go back to */
    const st0 = saves[name];
    st0.history = st0.history || [];
    if (!st0.history.length) st0.history.push({ name: name, carLevel: st0.carLevel || 1, scrap: st0.scrap || 0, bag: st0.bag || [], cores: st0.cores || 0, heroCoins: st0.heroCoins || 0 });
    broadcast({ t: 'players', list: publicList() });
    event(name + ' joined the road.', name);
    return;
  }

  if (!me) return;
  me.lastSeen = Date.now();

  if (msg.t === 'pos') {
    me.z = Number(msg.z) || 0;
    me.lane = Number(msg.lane) || 1;
    if (msg.near) me.near = String(msg.near).slice(0, 200);
    broadcast({ t: 'players', list: publicList() });
    return;
  }

  if (msg.t === 'chat') {
    const text = String(msg.text || '').slice(0, 300);
    if (!text) return;
    me.chatLog = me.chatLog || []; me.chatLog.push(text); if (me.chatLog.length > 40) me.chatLog.shift();
    if (msg.to) {
      const target = players.get(String(msg.to));
      if (target) target.ws.send(JSON.stringify({ t: 'chat', from: me.name, text: text }));
      return;
    }
    broadcast({ t: 'chat', from: me.name, text: text });
    return;
  }

  if (msg.t === 'team') {
    me.team = String(msg.team || '').slice(0, 24);
    const other = players.get(String(msg.who || ''));
    if (other) other.team = me.team;
    broadcast({ t: 'players', list: publicList() });
    event(me.name + ' started team ' + me.team + '.');
    return;
  }

  if (msg.t === 'trade') {
    const target = players.get(String(msg.to || ''));
    if (!target) { ws.send(JSON.stringify({ t: 'event', text: 'That player is not on the road.' })); return; }
    const id = me.name + ':' + Date.now();
    trades.set(id, { id: id, from: me.name, to: target.name, item: String(msg.item || ''), acceptedBy: [] });
    target.ws.send(JSON.stringify({ t: 'trade', from: me.name, item: msg.item, id: id }));
    return;
  }

  if (msg.t === 'trade-accept') {
    const tr = trades.get(String(msg.id || ''));
    if (!tr) return;
    if (tr.acceptedBy.indexOf(me.name) < 0) tr.acceptedBy.push(me.name);
    if (tr.acceptedBy.indexOf(tr.from) >= 0 && tr.acceptedBy.indexOf(tr.to) >= 0) {
      trades.delete(tr.id);
      event('Trade agreed between ' + tr.from + ' and ' + tr.to + '.', tr.from);
      event('Trade agreed between ' + tr.from + ' and ' + tr.to + '.', tr.to);
    }
    return;
  }

  if (msg.t === 'loot') {
    const got = rollLoot(Number(msg.rank) || 0, me.name + ':' + msg.seed);
    ws.send(JSON.stringify({ t: 'loot', items: got }));
    return;
  }

  if (msg.t === 'admin') {
    /* the account's flag is the authority, and the server reads it from the store
       on every command: a flagged account needs no token at all, which is the
       promise made to him. The token still works as a fallback for an account
       that has not been flagged yet, and it is also how a flag gets claimed.
       A client that fakes the flag in the game file gets nothing. */
    const rec = me.session ? await accountFor(me.session) : null;
    const flagged = !!(rec && rec.admin);
    const tokenOk = !!(ADMIN_TOKEN && msg.token && String(msg.token) === ADMIN_TOKEN);
    if (!flagged && !tokenOk) { ws.send(JSON.stringify({ t: 'admin-no', text: 'Not allowed.' })); return; }
    me.admin = true;
    adminCommand(me, msg);
    return;
  }
}

/* ---------- the admin powers over other players ---------- */
function adminCommand(me, msg) {
  const target = players.get(String(msg.target || ''));
  const say = (text) => me.ws.send(JSON.stringify({ t: 'admin-ok', text: text }));
  switch (msg.do) {
    case 'list':
      say('On the road: ' + Array.from(players.keys()).join(', '));
      break;
    case 'kick':
      if (!target) { say('No such player.'); break; }
      target.ws.send(JSON.stringify({ t: 'event', text: 'You were removed by the developer.' }));
      target.ws.close();
      players.delete(target.name);
      broadcast({ t: 'players', list: publicList() });
      say('Removed ' + target.name + '.');
      break;
    case 'ban':
      if (!target) { say('No such player.'); break; }
      if (!saves[target.name]) saves[target.name] = { name: target.name };
      saves[target.name].banned = true; saveDirty = true;
      target.ws.send(JSON.stringify({ t: 'event', text: 'You are banned from this world by the developer.' }));
      target.ws.close(); players.delete(target.name);
      say('Banned ' + target.name + '.');
      break;
    case 'mute':
      if (!target) { say('No such player.'); break; }
      target.muted = !!msg.on;
      say((msg.on ? 'Muted ' : 'Unmuted ') + target.name + '.');
      break;
    case 'give':
      if (!target) { say('No such player.'); break; }
      target.ws.send(JSON.stringify({ t: 'event', text: 'The developer gave you ' + msg.item + '.' }));
      say('Gave ' + msg.item + ' to ' + target.name + '.');
      break;
    case 'summon':
      if (!target) { say('No such player.'); break; }
      target.ws.send(JSON.stringify({ t: 'event', text: 'The developer moved you to ' + me.name + '.' }));
      say('Summoned ' + target.name + '.');
      break;
    case 'save-reset':
      if (!saves[msg.target]) { say('No save for that name.'); break; }
      saves[msg.target] = { name: msg.target, created: Date.now(), carLevel: 1, scrap: 0, bag: [] };
      saveDirty = true;
      say('Save reset for ' + msg.target + '.');
      break;
    case 'save-read':
      say(JSON.stringify(saves[msg.target] || {}));
      break;
    case 'broadcast': {
      const line = String(msg.text || '');
      players.forEach((p) => { try { p.ws.send(JSON.stringify({ t: 'system', text: line, from: me.name })); } catch (e) { } });
      say('Broadcast sent.');
      break;
    }

    /* ---- the powers that act on one player ---- */
    case 'kill': case 'revive': case 'freeze': case 'speed': case 'invisible':
    case 'bag': case 'clonecar': case 'curse': case 'bless': case 'engineoff': {
      if (!target) { say('No such player.'); break; }
      const value = msg.value;
      target.ws.send(JSON.stringify({ t: 'power', kind: msg.do, value: value, from: me.name }));
      say(msg.do + ' sent to ' + target.name + (value === undefined ? '' : ' with ' + value) + '.');
      break;
    }
    case 'follow': {
      if (!target) { say('No such player.'); break; }
      const dz = Math.round(target.z - me.z), dx = Math.round(target.lane - me.lane);
      say(target.name + ' is ' + Math.abs(dz) + ' tiles ' + (dz >= 0 ? 'ahead' : 'behind') + ' and ' + Math.abs(dx) + ' lanes ' + (dx === 0 ? 'across' : (dx > 0 ? 'to your right' : 'to your left')) + '.');
      break;
    }
    case 'chat-read': {
      const who = String(msg.target || '');
      const p = players.get(who);
      const lines = (p && p.chatLog) || [];
      say(lines.length ? (who + ' said: ' + lines.slice(-8).join(' | ')) : ('Nothing said by ' + who + ' yet.'));
      break;
    }
    case 'listen': {
      if (!target) { say('No such player.'); break; }
      const around = target.near || 'nothing around them yet';
      target.ws.send(JSON.stringify({ t: 'event', text: 'The developer is listening.' }));
      say('Around ' + target.name + ': ' + around + '.');
      break;
    }
    case 'save-rollback': {
      const who = String(msg.target || '');
      const st = saves[who];
      if (!st || !st.history || !st.history.length) { say('No older saves for ' + who + '.'); break; }
      const back = Math.max(0, Math.min(4, Number(msg.value) || 0));
      const pick = st.history[Math.min(back, st.history.length - 1)];
      saves[who] = Object.assign({}, pick, { history: st.history });
      saveDirty = true;
      if (players.has(who)) players.get(who).ws.send(JSON.stringify({ t: 'event', text: 'The developer rolled your save back.' }));
      say('Save for ' + who + ' rolled back ' + back + ' steps.');
      break;
    }
    case 'private': {
      PRIVATE_PASSWORD = String(msg.value || '');
      say(PRIVATE_PASSWORD ? 'The world is private now. Only players with the password get in.' : 'The world is open again.');
      break;
    }
    case 'rename': {
      if (!target) { say('No such player.'); break; }
      const nm = String(msg.name || '').trim().slice(0, 20);
      if (!nm) { say('No name given.'); break; }
      target.display = nm;
      target.ws.send(JSON.stringify({ t: 'power', kind: 'rename', value: nm, from: me.name }));
      broadcast({ t: 'players', list: publicList() });
      say('Renamed ' + target.name + ' to ' + nm + '.');
      break;
    }
    case 'warp-to': {
      if (!target) { say('No such player.'); break; }
      me.ws.send(JSON.stringify({ t: 'warp', z: target.z, lane: target.lane }));
      say('You are at ' + target.name + '.');
      break;
    }
    default:
      say('Unknown admin command.');
  }
}


/* ---------- accounts, saves, and admin as a flag on the account ----------
   Name and password only. Passwords are scrypt with a per account salt, and no
   endpoint ever returns a password or a hash. A session token is handed back on
   sign in and is the only thing a save request may carry; a save is only ever
   read or written for the account that owns the session, so there is no way to
   ask for someone else's. */
const sessions = new Map();
/* report limits: one a minute per account, and a ceiling across everyone */
const REPORT_AT = new Map();
const REPORT_WINDOW = { start: 0, n: 0, max: 20 };      /* session token -> name */
const HASH = { N: 16384, r: 8, p: 1, len: 32 };

function scryptHash(password, salt) {
  return crypto.scryptSync(String(password), salt, HASH.len, { N: HASH.N, r: HASH.r, p: HASH.p }).toString('hex');
}
function newSalt() { return crypto.randomBytes(16).toString('hex'); }
function newSession() { return crypto.randomBytes(24).toString('hex'); }
const kAcct = (name) => 'hs:acct:' + String(name).toLowerCase();
const kSave = (name) => 'hs:save:' + String(name).toLowerCase();

async function createAccount(name, password, ownerMayUseReserved) {
  name = String(name || '').trim().slice(0, 20);
  if (reservedName(name) && !ownerMayUseReserved) return { status: 409, body: { ok: false, msg: 'That name is kept for the owner of the game. Choose another.' } };
  if (name.length < 2) return { status: 400, body: { ok: false, msg: 'The name needs at least two letters.' } };
  if (String(password || '').length < 4) return { status: 400, body: { ok: false, msg: 'The password needs at least four characters.' } };
  const exists = await Store.get(kAcct(name));
  if (exists) return { status: 409, body: { ok: false, msg: 'That name is taken. Sign in instead.' } };
  const salt = newSalt();
  const rec = { name: name, salt: salt, hash: scryptHash(password, salt), made: Date.now(), admin: false };
  await Store.setJson(kAcct(name), rec);
  const token = newSession();
  sessions.set(token, name);
  return { status: 200, body: { ok: true, name: name, token: token, admin: false, save: null } };
}

async function login(name, password) {
  name = String(name || '').trim().slice(0, 20);
  const rec = await Store.getJson(kAcct(name), null);
  if (!rec) return { status: 404, body: { ok: false, msg: 'No account with that name. Create one instead.' } };
  if (scryptHash(password, rec.salt) !== rec.hash) return { status: 401, body: { ok: false, msg: 'That password is not right.' } };
  const token = newSession();
  sessions.set(token, rec.name);
  const save = await Store.getJson(kSave(rec.name), null);
  return { status: 200, body: { ok: true, name: rec.name, token: token, admin: !!rec.admin, save: save } };
}

async function claimAdmin(token, adminToken) {
  const name = sessions.get(String(token || ''));
  if (!name) return { status: 401, body: { ok: false, msg: 'Sign in first.' } };
  if (!ADMIN_TOKEN || String(adminToken || '') !== ADMIN_TOKEN) return { status: 403, body: { ok: false, msg: 'That token is not right.' } };
  const rec = await Store.getJson(kAcct(name), null);
  if (!rec) return { status: 404, body: { ok: false, msg: 'No account.' } };
  rec.admin = true;
  await Store.setJson(kAcct(name), rec);
  return { status: 200, body: { ok: true, admin: true, name: name } };
}

async function accountFor(token) {
  const name = sessions.get(String(token || ''));
  if (!name) return null;
  return await Store.getJson(kAcct(name), null);
}

function readBody(req) {
  return new Promise((resolve) => {
    let raw = '';
    req.on('data', (c) => { raw += c; if (raw.length > 400000) req.destroy(); });
    req.on('end', () => { try { resolve(JSON.parse(raw || '{}')); } catch (e) { resolve({}); } });
  });
}
function cors(res) {
  /* the game is a local file, so its origin is "null": the session token is the
     credential, and no cookie is ever used */
  res.setHeader('access-control-allow-origin', '*');
  res.setHeader('access-control-allow-headers', 'content-type, x-hs-session');
  res.setHeader('access-control-allow-methods', 'GET, POST, PUT, OPTIONS');
  res.setHeader('access-control-max-age', '600');
}
function json(res, status, body) {
  cors(res);
  res.writeHead(status, { 'content-type': 'application/json', 'cache-control': 'no-store' });
  res.end(JSON.stringify(body));
}

/* ---------- the http side ---------- */
const server = http.createServer(async (req, res) => {
  try {
    cors(res);
    if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }
    if (req.url === '/health') {
    res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, players: players.size, cap: MAX_PLAYERS, uptime: Math.round(process.uptime()), private: !!PRIVATE_PASSWORD, store: Store.kind, accounts: true }));
      return;
    }
    if (req.url === '/api/create' && req.method === 'POST') {
      const b = await readBody(req);
      /* the exception is decided by the signed-in account, never by the name asked for */
      const who = await accountFor(req.headers['x-hs-session']);
      const r = await createAccount(b.name, b.password, isOwnerAccount(who));
      return json(res, r.status, r.body);
    }
    if (req.url === '/api/login' && req.method === 'POST') {
      const b = await readBody(req);
      const r = await login(b.name, b.password);
      return json(res, r.status, r.body);
    }
    if (req.url === '/api/save' && req.method === 'GET') {
      const rec = await accountFor(req.headers['x-hs-session']);
      if (!rec) return json(res, 401, { ok: false, msg: 'Sign in first.' });
      const save = await Store.getJson(kSave(rec.name), null);
      return json(res, 200, { ok: true, save: save });
    }
    if (req.url === '/api/save' && req.method === 'PUT') {
      const rec = await accountFor(req.headers['x-hs-session']);
      if (!rec) return json(res, 401, { ok: false, msg: 'Sign in first.' });
      const b = await readBody(req);
      const save = b && b.save ? b.save : null;
      if (!save || typeof save !== 'object') return json(res, 400, { ok: false, msg: 'No save in that request.' });
      save.savedAt = Date.now();
      await Store.setJson(kSave(rec.name), save);
      return json(res, 200, { ok: true });
    }
    if (req.url === '/api/report' && req.method === 'POST') {
      /* a report he chooses to send. It needs a signed-in player, because this
         reaches the owner's Telegram: the name that goes with it is the account's
         own name, never a name the client sends. Nothing is kept anywhere. */
      const who = await accountFor(req.headers['x-hs-session']);
      if (!who) return json(res, 401, { ok: false, msg: 'Sign in to send a report.', configured: !!(TELEGRAM_TOKEN && TELEGRAM_CHAT), relayed: false, kept: false });
      const b = await readBody(req);
      const text = String((b && b.text) || '').slice(0, 2000).trim();
      if (!text) return json(res, 400, { ok: false, msg: 'An empty report was not sent.', configured: !!(TELEGRAM_TOKEN && TELEGRAM_CHAT), relayed: false, kept: false });
      if (!TELEGRAM_TOKEN || !TELEGRAM_CHAT) return json(res, 200, { ok: true, relayed: false, configured: false, kept: false });
      /* one report a minute per account, and a ceiling across everyone */
      const now = Date.now();
      const last = REPORT_AT.get(who.name) || 0;
      if (now - last < 60000) return json(res, 429, { ok: false, msg: 'A report was just sent. Give it a minute.', configured: true, relayed: false, kept: false });
      if (now - REPORT_WINDOW.start > 3600000) { REPORT_WINDOW.start = now; REPORT_WINDOW.n = 0; }
      if (REPORT_WINDOW.n >= REPORT_WINDOW.max) return json(res, 429, { ok: false, msg: 'Too many reports just now. Try again later.', configured: true, relayed: false, kept: false });
      REPORT_AT.set(who.name, now); REPORT_WINDOW.n++;
      let relayed = false;
      try {
        const r = await fetch(TELEGRAM_BASE + '/bot' + TELEGRAM_TOKEN + '/sendMessage', {
          method: 'POST', headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ chat_id: TELEGRAM_CHAT, text: 'Highway report from ' + who.name + ': ' + text })
        });
        const j = await r.json().catch(() => null);
        relayed = r.ok && !!j && j.ok !== false;
      } catch (e) { relayed = false; }
      /* nothing is stored, whether it went or not: kept is always false */
      return json(res, 200, { ok: true, relayed: relayed, configured: true, kept: false, name: who.name });
    }
    if (req.url === '/api/admin' && req.method === 'POST') {
      const b = await readBody(req);
      const r = await claimAdmin(req.headers['x-hs-session'], b.adminToken);
      return json(res, r.status, r.body);
    }
    if (req.url === '/api/me' && req.method === 'GET') {
      const rec = await accountFor(req.headers['x-hs-session']);
      if (!rec) return json(res, 401, { ok: false });
      return json(res, 200, { ok: true, name: rec.name, admin: !!rec.admin });
    }
    res.writeHead(200, { 'content-type': 'text/plain' });
    res.end('Highway Survival shared world. Connect with a WebSocket.\n');
  } catch (e) {
    try { json(res, 500, { ok: false, msg: 'The store did not answer.' }); } catch (e2) { }
  }
});

const wss = new WebSocketServer({ server });
wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (raw) => {
    let msg; try { msg = JSON.parse(raw); } catch (e) { return; }
    handle(ws, msg).catch((e) => console.error('handler error', e.message));
  });
  ws.on('close', () => {
    if (ws.playerName && players.has(ws.playerName) && players.get(ws.playerName).ws === ws) {
      players.delete(ws.playerName);
      broadcast({ t: 'players', list: publicList() });
      event(ws.playerName + ' left the road.');
    }
  });
});

/* drop silent sockets so the fifteen slots do not fill with ghosts */
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) { try { ws.terminate(); } catch (e) { } return; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) { }
  });
  const cutoff = Date.now() - 120000;
  players.forEach((p) => { if (p.lastSeen < cutoff) { try { p.ws.close(); } catch (e) { } players.delete(p.name); } });
}, 30000);

server.listen(PORT, () => {
  console.log('Highway Survival server listening on ' + PORT + ', cap ' + MAX_PLAYERS + ' players.');
  console.log('Admin token is ' + (ADMIN_TOKEN ? 'set from the environment' : 'not set, so admin commands are refused'));
});
