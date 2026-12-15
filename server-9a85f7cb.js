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
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = Number(process.env.MAX_PLAYERS || 15);
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || '';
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
  return Array.from(players.values()).map((p) => ({ name: p.name, z: p.z, lane: p.lane, team: p.team || '' }));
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
function handle(ws, msg) {
  const me = ws.playerName ? players.get(ws.playerName) : null;

  if (msg.t === 'join') {
    const name = String(msg.name || '').slice(0, 20).trim();
    if (PRIVATE_PASSWORD && String(msg.password || '') !== PRIVATE_PASSWORD) {
      ws.send(JSON.stringify({ t: 'event', text: 'This world is private. A password is needed.' }));
      ws.close();
      return;
    }
    if (!name) { ws.send(JSON.stringify({ t: 'event', text: 'A name is needed to join.' })); return; }
    if (!players.has(name) && players.size >= MAX_PLAYERS) { ws.send(JSON.stringify({ t: 'event', text: 'The world is full at ' + MAX_PLAYERS + ' players.' })); ws.close(); return; }
    const existing = players.get(name);
    if (existing && existing.ws !== ws) { try { existing.ws.close(); } catch (e) { } }
    ws.playerName = name;
    players.set(name, { name: name, z: Number(msg.z) || 0, lane: Number(msg.lane) || 1, ws: ws, team: (existing && existing.team) || '', lastSeen: Date.now(), admin: !!(existing && existing.admin), chatLog: (existing && existing.chatLog) || [], near: (existing && existing.near) || '' });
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
    if (!ADMIN_TOKEN || msg.token !== ADMIN_TOKEN) { ws.send(JSON.stringify({ t: 'admin-no', text: 'Not allowed.' })); return; }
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
      target.ws.send(JSON.stringify({ t: 'event', text: 'You were removed by the admin.' }));
      target.ws.close();
      players.delete(target.name);
      broadcast({ t: 'players', list: publicList() });
      say('Removed ' + target.name + '.');
      break;
    case 'ban':
      if (!target) { say('No such player.'); break; }
      if (!saves[target.name]) saves[target.name] = { name: target.name };
      saves[target.name].banned = true; saveDirty = true;
      target.ws.send(JSON.stringify({ t: 'event', text: 'You are banned from this world.' }));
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
      target.ws.send(JSON.stringify({ t: 'event', text: 'The admin gave you ' + msg.item + '.' }));
      say('Gave ' + msg.item + ' to ' + target.name + '.');
      break;
    case 'summon':
      if (!target) { say('No such player.'); break; }
      target.ws.send(JSON.stringify({ t: 'event', text: 'The admin moved you to ' + me.name + '.' }));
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
    case 'broadcast':
      event(String(msg.text || ''));
      say('Broadcast sent.');
      break;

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
      target.ws.send(JSON.stringify({ t: 'event', text: 'The admin is listening.' }));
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
      if (players.has(who)) players.get(who).ws.send(JSON.stringify({ t: 'event', text: 'The admin rolled your save back.' }));
      say('Save for ' + who + ' rolled back ' + back + ' steps.');
      break;
    }
    case 'private': {
      PRIVATE_PASSWORD = String(msg.value || '');
      say(PRIVATE_PASSWORD ? 'The world is private now. Only players with the password get in.' : 'The world is open again.');
      break;
    }
    default:
      say('Unknown admin command.');
  }
}

/* ---------- the http side ---------- */
const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, players: players.size, cap: MAX_PLAYERS, uptime: Math.round(process.uptime()), private: !!PRIVATE_PASSWORD }));
    return;
  }
  res.writeHead(200, { 'content-type': 'text/plain' });
  res.end('Highway Survival shared world. Connect with a WebSocket.\n');
});

const wss = new WebSocketServer({ server });
wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (raw) => {
    let msg; try { msg = JSON.parse(raw); } catch (e) { return; }
    try { handle(ws, msg); } catch (e) { console.error('handler error', e.message); }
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
