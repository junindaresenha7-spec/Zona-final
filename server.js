'use strict';
/* ============================================================
   ZONA FINAL 3D · servidor online
   - contas (ID de 8 números + nome único), salvas em data.json
   - amigos: buscar/adicionar por ID ou nome, aceitar, recusar, remover
   - presença (online / no lobby / jogando) e convites para sala
   - partidas battle royale de até 12 jogadores (vida e zona no servidor)
   ============================================================ */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, 'data.json');
const GAME_FILE = path.join(__dirname, 'index.html');
const ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);

const MAX_PLAYERS = 12, MIN_PLAYERS = 2, QUEUE_WAIT = +process.env.QUEUE_WAIT || 15000, GRACE = 3000;
const TEAM_SIZE = { solo: 1, duo: 2, squad: 4 };
const parties = new Map();                // código -> grupo de amigos
const validMode = m => (m === 'solo' || m === 'duo' || m === 'squad') ? m : null;
const MAX_FRIENDS = 100, MAX_REQ = 50;

/* ---------- persistência ---------- */
let db = { players: {} };
try { db = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')); } catch (e) {}
db.players = db.players || {};
const byName = new Map();
for (const p of Object.values(db.players)) byName.set(p.name.toLowerCase(), p.id);
let saveT = null;
function save() {
  clearTimeout(saveT);
  saveT = setTimeout(() => {
    fs.writeFile(DATA_FILE + '.tmp', JSON.stringify(db), err => {
      if (!err) fs.rename(DATA_FILE + '.tmp', DATA_FILE, () => {});
    });
  }, 500);
}

/* ---------- utilidades ---------- */
const online = new Map();            // id -> conexão
const rooms = new Map();             // código -> sala
const send = (c, o) => { if (c && c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); };
const err = (c, code, extra) => send(c, Object.assign({ t: 'err', code }, extra));
const NAME_RE = /^[\p{L}\p{N}_.\- ]{3,12}$/u;
function cleanName(n) {
  n = String(n || '').trim().replace(/\s+/g, ' ');
  if (!NAME_RE.test(n) || /^\d{8}$/.test(n)) return null;
  return n;
}
const norm = q => String(q || '').trim().replace(/^#/, '').replace(/\s+/g, ' ');
const isId = q => /^\d{8}$/.test(q.replace(/\s/g, ''));
function newId() {
  let id;
  do { id = String(crypto.randomInt(10000000, 100000000)); } while (db.players[id]);
  return id;
}
function resolve(q) {
  q = norm(q);
  if (isId(q)) return db.players[q.replace(/\s/g, '')] || null;
  const id = byName.get(q.toLowerCase());
  return id ? db.players[id] : null;
}
function status(id) {
  const c = online.get(id);
  if (!c) return 'off';
  if (!c.room) return 'menu';
  return c.room.state === 'play' ? 'play' : 'lobby';
}
const pub = id => {
  const q = db.players[id];
  if (!q) return null;
  const c = online.get(id);
  return { id: q.id, name: q.name, st: status(id), lvl: c ? c.lvl : 0 };
};
const payload = p => ({
  t: 'friends',
  friends: p.friends.map(pub).filter(Boolean),
  inReq: p.inReq.map(pub).filter(Boolean),
  outReq: p.outReq.map(pub).filter(Boolean)
});
const pushFriends = id => { const c = online.get(id); if (c && db.players[id]) send(c, payload(db.players[id])); };
const presence = id => { const p = db.players[id]; if (p) for (const f of p.friends) pushFriends(f); };

/* ---------- amigos ---------- */
function unlink(a, b) {
  for (const k of ['friends', 'inReq', 'outReq']) {
    a[k] = a[k].filter(x => x !== b.id);
    b[k] = b[k].filter(x => x !== a.id);
  }
}
function makeFriends(a, b) {
  unlink(a, b);
  a.friends.push(b.id); b.friends.push(a.id);
  save(); pushFriends(a.id); pushFriends(b.id);
  send(online.get(a.id), { t: 'ok', code: 'now_friends', name: b.name });
  send(online.get(b.id), { t: 'ok', code: 'now_friends', name: a.name });
}

/* ---------- salas e partidas ---------- */
const WP = [
  { bd: 22, hd: 55, far: 90, pl: 1, rt: .11 },
  { bd: 13, hd: 30, far: 60, pl: 1, rt: .07 },
  { bd: 12, hd: 20, far: 30, pl: 8, rt: .75 },
  { bd: 85, hd: 150, far: 130, pl: 1, rt: 1.1 }
];
function roomCode() {
  let s;
  do { s = crypto.randomBytes(3).toString('hex').toUpperCase().slice(0, 5); } while (rooms.has(s));
  return s;
}
function newRoom(priv, mode) {
  const r = { code: roomCode(), priv: !!priv, mode: mode || 'solo', leader: null, members: [], state: 'wait', startAt: null, timer: null, ps: new Map(), zone: { x: 0, z: 0 }, t0: 0, tick: null, snap: null };
  rooms.set(r.code, r);
  return r;
}
const bcast = (r, o, except) => { for (const c of r.members) if (c !== except) send(c, o); };
function sendRoom(r) {
  bcast(r, {
    t: 'room', code: r.code, priv: r.priv, mode: r.mode, leader: r.leader, startAt: r.startAt, now: Date.now(), max: MAX_PLAYERS,
    members: r.members.map(c => ({ id: c.id, name: db.players[c.id].name, lvl: c.lvl }))
  });
}
function setStart(r, ms) {
  clearTimeout(r.timer);
  r.startAt = Date.now() + ms;
  r.timer = setTimeout(() => startMatch(r), ms);
}
/* monta as equipes da sala: grupos de amigos ficam juntos, o resto completa as vagas */
function buildTeams(r) {
  const size = TEAM_SIZE[r.mode] || 1;
  if (size === 1) return r.members.map(c => [c]);
  const groups = new Map();
  for (const c of r.members) {
    const k = c.party ? c.party.code : 's' + c.id;
    if (!groups.has(k)) groups.set(k, []);
    groups.get(k).push(c);
  }
  const gs = [...groups.values()].sort((a, b) => b.length - a.length);
  const teams = [];
  for (const g of gs) {
    let t = teams.find(x => x.length + g.length <= size);
    if (!t) { t = []; teams.push(t); }
    t.push(...g);
  }
  return teams;
}
function enough(r) {
  return r.mode === 'solo' ? r.members.length >= MIN_PLAYERS : buildTeams(r).length >= 2;
}
function schedule(r) {
  if (r.state !== 'wait') return;
  const n = r.members.length;
  if (n >= MAX_PLAYERS) { if (!r.startAt || r.startAt - Date.now() > 3000) setStart(r, 3000); }
  else if (!r.priv && enough(r)) { if (!r.startAt) setStart(r, QUEUE_WAIT); }
  else if (!enough(r) || r.priv) { clearTimeout(r.timer); r.timer = null; r.startAt = null; }
}
function destroyRoom(r) {
  clearTimeout(r.timer); clearInterval(r.tick); clearInterval(r.snap);
  for (const c of r.members) c.room = null;
  rooms.delete(r.code);
}
function joinRoom(c, r) {
  if (c.room === r) return true;
  if (r.state !== 'wait') { err(c, 'room_gone'); return false; }
  if (r.members.length >= MAX_PLAYERS) { err(c, 'room_full'); return false; }
  leaveRoom(c);
  r.members.push(c); c.room = r;
  if (!r.leader) r.leader = c.id;
  schedule(r); sendRoom(r); presence(c.id);
  return true;
}
function leaveRoom(c) {
  const r = c.room;
  if (!r) return;
  c.room = null;
  r.members = r.members.filter(x => x !== c);
  if (r.state === 'wait') {
    if (r.leader === c.id) r.leader = r.members[0] ? r.members[0].id : null;
    if (!r.members.length) destroyRoom(r); else { schedule(r); sendRoom(r); }
  } else if (r.state === 'play') {
    const s = r.ps.get(c.id);
    if (s && s.alive) kill(r, s, null, true);
    if (!r.members.length) destroyRoom(r);
  } else if (!r.members.length) destroyRoom(r);
  presence(c.id);
}
function startMatch(r) {
  if (r.state !== 'wait' || !enough(r)) { r.timer = null; r.startAt = null; return; }
  r.state = 'play'; r.timer = null;
  const seed = crypto.randomInt(1, 2 ** 31);
  r.zone = { x: Math.round((Math.random() * 30 - 15) * 10) / 10, z: Math.round((Math.random() * 30 - 15) * 10) / 10 };
  r.t0 = Date.now();
  const teams = buildTeams(r), nt = teams.length, n = r.members.length, off = Math.random() * 6.283, list = [];
  teams.forEach((tm, ti) => {
    const a = off + ti / nt * 6.283 + (Math.random() - .5) * .25;
    const bx = Math.cos(a) * 75, bz = Math.sin(a) * 75, px = -Math.sin(a), pz = Math.cos(a);
    tm.forEach((c, j) => {
      const o = (j - (tm.length - 1) / 2) * 4, x = bx + px * o, z = bz + pz * o;
      const yaw = Math.atan2(x, z);
      c.team = ti;
      r.ps.set(c.id, { id: c.id, name: db.players[c.id].name, team: ti, x, y: 0, z, yaw, pitch: 0, w: 0, sp: 0, cr: 0, hp: 100, alive: true, k: 0, healAt: 0, healN: 0, bucket: 16, bt: Date.now(), shB: 40, shT: Date.now(), lastSt: 0 });
      list.push({ id: c.id, name: db.players[c.id].name, skin: c.skin, tm: ti, x: Math.round(x * 10) / 10, z: Math.round(z * 10) / 10, yaw: Math.round(yaw * 100) / 100 });
    });
  });
  for (const c of r.members) send(c, { t: 'start', you: c.id, seed, zone: r.zone, players: list, total: n, mode: r.mode, teams: nt });
  for (const c of r.members) presence(c.id);
  r.tick = setInterval(() => zoneTick(r), 1000);
  r.snap = setInterval(() => snapshot(r), 70);
}
function zoneTick(r) {
  if (r.state !== 'play') return;
  const q = (Date.now() - r.t0) / 1000, zr = q < 20 ? 115 : Math.max(7, 115 - (q - 20) * .8);
  r.zq = (r.zq || 0) + 1;
  if (r.zq % 5 === 0) bcast(r, { t: 'sync', q: Math.round(q * 10) / 10 });
  for (const s of [...r.ps.values()]) {
    if (s.alive && Math.hypot(s.x - r.zone.x, s.z - r.zone.z) > zr) damage(r, s, 4, null);
  }
}
function snapshot(r) {
  if (r.state !== 'play') return;
  const p = [];
  for (const s of r.ps.values()) {
    if (!s.alive) continue;
    p.push([s.id, +s.x.toFixed(2), +s.y.toFixed(2), +s.z.toFixed(2), +s.yaw.toFixed(3), +s.pitch.toFixed(3), s.w, +s.sp.toFixed(1), s.cr, Math.round(s.hp)]);
  }
  bcast(r, { t: 'snap', p });
}
function damage(r, v, d, by) {
  if (r.state !== 'play' || !v.alive) return;
  v.hp -= d;
  const c = online.get(v.id);
  send(c, { t: 'hp', hp: Math.max(0, Math.round(v.hp)), by: by ? by.id : null });
  if (v.hp <= 0) kill(r, v, by, false);
}
function kill(r, v, by, left) {
  if (!v.alive) return;
  v.alive = false; v.hp = 0;
  if (by) by.k++;
  const alive = [...r.ps.values()].filter(s => s.alive);
  const at = new Set(alive.map(s => s.team));
  bcast(r, { t: 'dead', id: v.id, by: by ? by.id : null, rank: at.size + (at.has(v.team) ? 0 : 1), left: !!left });
  if (at.size <= 1 && r.state === 'play') {
    r.state = 'end';
    clearInterval(r.tick); clearInterval(r.snap);
    bcast(r, { t: 'end', winner: alive[0] ? alive[0].id : null, team: alive[0] ? alive[0].team : null });
    setTimeout(() => { if (rooms.get(r.code) === r) destroyRoom(r); }, 30000);
    for (const c of r.members) presence(c.id);
  }
}

/* ---------- grupos (duo / esquadrão) ---------- */
const pmembers = p => p.members.map(c => ({ id: c.id, name: db.players[c.id].name, lvl: c.lvl, skin: c.skin }));
function pushParty(p) {
  const o = { t: 'party', code: p.code, leader: p.leader, mode: p.mode, size: TEAM_SIZE[p.mode], members: pmembers(p) };
  for (const c of p.members) send(c, o);
}
function newParty(c, mode) {
  let code;
  do { code = 'P' + crypto.randomBytes(3).toString('hex').toUpperCase().slice(0, 5); } while (parties.has(code));
  const p = { code, leader: c.id, mode, members: [c] };
  parties.set(code, p); c.party = p;
  return p;
}
function leaveParty(c) {
  const p = c.party;
  if (!p) return;
  c.party = null;
  p.members = p.members.filter(x => x !== c);
  send(c, { t: 'party', none: 1 });
  if (c.room && c.room.state === 'wait') leaveRoom(c);
  if (p.members.length <= 1) {
    for (const m of p.members) { m.party = null; send(m, { t: 'party', none: 1 }); }
    parties.delete(p.code);
    return;
  }
  if (p.leader === c.id) p.leader = p.members[0].id;
  pushParty(p);
}
function joinGroup(list, r) {
  if (r.state !== 'wait') { for (const c of list) err(c, 'room_gone'); return false; }
  if (r.members.length + list.filter(c => c.room !== r).length > MAX_PLAYERS) { err(list[0], 'room_full'); return false; }
  for (const c of list) {
    if (c.room === r) continue;
    leaveRoom(c);
    r.members.push(c); c.room = r;
    if (!r.leader) r.leader = c.id;
  }
  schedule(r); sendRoom(r);
  for (const c of list) presence(c.id);
  return true;
}

/* ---------- mensagens do jogo ---------- */
const num = (v, lo, hi) => (typeof v === 'number' && isFinite(v)) ? Math.max(lo, Math.min(hi, v)) : null;
function gameMsg(c, m) {
  const r = c.room;
  if (!r || r.state !== 'play') return;
  const s = r.ps.get(c.id);
  if (!s) return;
  const now = Date.now();
  if (m.t === 'st') {
    if (!s.alive || now - s.lastSt < 30) return;
    const x = num(m.x, -130, 130), y = num(m.y, -10, 140), z = num(m.z, -130, 130);
    if (x === null || y === null || z === null) return;
    s.lastSt = now; s.x = x; s.y = y; s.z = z;
    s.yaw = num(m.yaw, -1e4, 1e4) || 0; s.pitch = num(m.pitch, -2, 2) || 0;
    s.w = (m.w | 0) & 3; s.sp = num(m.sp, 0, 30) || 0; s.cr = m.cr ? 1 : 0;
  } else if (m.t === 'shot') {
    if (!s.alive) return;
    s.shB = Math.min(40, s.shB + (now - s.shT) / 1000 * 40); s.shT = now;
    if (s.shB < 1) return; s.shB--;
    const a = m.a, b = m.b;
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== 3 || b.length !== 3) return;
    if (![...a, ...b].every(v => typeof v === 'number' && isFinite(v))) return;
    bcast(r, { t: 'shot', i: c.id, w: s.w, a, b }, c);
  } else if (m.t === 'hit') {
    const v = r.ps.get(String(m.to));
    if (!s.alive || !v || !v.alive || v === s || v.team === s.team || now < r.t0 + GRACE) return;
    const w = WP[s.w] || WP[0];
    s.bucket = Math.min(16, s.bucket + (now - s.bt) / 1000 * (w.pl / w.rt * 1.6)); s.bt = now;
    if (s.bucket < 1) return; s.bucket--;
    if (Math.hypot(s.x - v.x, s.z - v.z) > w.far + 20) return;
    damage(r, v, m.h ? w.hd : w.bd, s);
  } else if (m.t === 'heal') {
    if (!s.alive || s.hp >= 100 || now < s.healAt) return;
    s.healAt = now + 6000;
    setTimeout(() => {
      if (!s.alive || r.state !== 'play') return;
      s.hp = Math.min(100, s.hp + 45);
      send(c, { t: 'hp', hp: Math.round(s.hp), by: null });
    }, 1600);
  }
}

/* ---------- mensagens gerais ---------- */
function bind(c, p) {
  const old = online.get(p.id);
  if (old && old !== c) { send(old, { t: 'kicked' }); leaveRoom(old); leaveParty(old); old.id = null; try { old.ws.close(); } catch (e) {} }
  c.id = p.id; online.set(p.id, c);
  send(c, Object.assign({ t: 'welcome', id: p.id, name: p.name, token: p.token }, payload(p), { t: 'welcome' }));
  presence(p.id);
}
function handle(c, m) {
  if (!m || typeof m.t !== 'string') return;
  if (m.t === 'ping') return send(c, { t: 'pong', n: m.n });
  if (m.t === 'hello') {
    const p = db.players[String(m.id)];
    if (p && typeof m.token === 'string' && p.token === m.token) return bind(c, p);
    return send(c, { t: 'auth' });
  }
  if (m.t === 'register') {
    if (c.id) return;
    const name = cleanName(m.name);
    if (!name) return err(c, 'name_invalid');
    if (byName.has(name.toLowerCase())) return err(c, 'name_taken');
    const p = { id: newId(), name, token: crypto.randomBytes(16).toString('hex'), friends: [], inReq: [], outReq: [], created: Date.now() };
    db.players[p.id] = p; byName.set(name.toLowerCase(), p.id); save();
    return bind(c, p);
  }
  if (!c.id) return send(c, { t: 'auth' });
  const me = db.players[c.id];
  if (!me) return;

  switch (m.t) {
    case 'rename': {
      const name = cleanName(m.name);
      if (!name) return err(c, 'name_invalid');
      const cur = byName.get(name.toLowerCase());
      if (cur && cur !== me.id) return err(c, 'name_taken');
      byName.delete(me.name.toLowerCase()); me.name = name; byName.set(name.toLowerCase(), me.id); save();
      send(c, { t: 'renamed', name });
      presence(me.id);
      if (c.room && c.room.state === 'wait') sendRoom(c.room);
      return;
    }
    case 'profile':
      c.skin = String(m.skin || 'rec').replace(/[^a-z0-9_]/gi, '').slice(0, 12) || 'rec';
      c.lvl = Math.max(1, Math.min(999, m.lvl | 0 || 1));
      return;
    case 'search': {
      const q = norm(m.q).toLowerCase(), out = [];
      if (isId(q)) { const p = db.players[q.replace(/\s/g, '')]; if (p) out.push(p); }
      else if (q.length >= 2) for (const p of Object.values(db.players)) { if (p.name.toLowerCase().startsWith(q)) out.push(p); if (out.length > 9) break; }
      return send(c, {
        t: 'search', q: m.q,
        results: out.filter(p => p.id !== me.id).slice(0, 8).map(p => Object.assign(pub(p.id), { rel: me.friends.includes(p.id) ? 'friend' : me.outReq.includes(p.id) ? 'sent' : me.inReq.includes(p.id) ? 'recv' : 'none' }))
      });
    }
    case 'fadd': {
      const q = resolve(m.q);
      if (!q) return err(c, 'not_found');
      if (q.id === me.id) return err(c, 'self');
      if (me.friends.includes(q.id)) return err(c, 'already');
      if (me.outReq.includes(q.id)) return err(c, 'sent');
      if (me.inReq.includes(q.id)) return makeFriends(me, q);
      if (me.friends.length >= MAX_FRIENDS || me.outReq.length >= MAX_REQ || q.inReq.length >= MAX_REQ) return err(c, 'limit');
      me.outReq.push(q.id); q.inReq.push(me.id); save();
      pushFriends(me.id); pushFriends(q.id);
      send(online.get(q.id), { t: 'toast', k: 'req', from: pub(me.id) });
      return send(c, { t: 'ok', code: 'req_sent', name: q.name });
    }
    case 'faccept': {
      const q = db.players[String(m.id)];
      if (!q || !me.inReq.includes(q.id)) return err(c, 'not_found');
      if (me.friends.length >= MAX_FRIENDS) return err(c, 'limit');
      return makeFriends(me, q);
    }
    case 'fdecline': case 'fcancel': case 'fremove': {
      const q = db.players[String(m.id)];
      if (!q) return;
      unlink(me, q); save(); pushFriends(me.id); pushFriends(q.id);
      return;
    }
    case 'fget': return send(c, payload(me));
    case 'queue': {
      const p = c.party;
      let mode = validMode(m.mode) || 'solo', group = [c];
      if (p) {
        if (p.leader !== c.id) return err(c, 'not_leader');
        mode = p.mode; group = p.members.slice();
        if (group.some(x => x.room && x.room.state !== 'wait')) return err(c, 'busy');
      }
      if (c.room && c.room.state === 'wait' && !c.room.priv) return sendRoom(c.room);
      let r = null, best = -1;
      for (const x of rooms.values()) {
        if (!x.priv && x.mode === mode && x.state === 'wait' && x.members.length + group.length <= MAX_PLAYERS && x.members.length > best) { r = x; best = x.members.length; }
      }
      if (!r) r = newRoom(false, mode);
      return void joinGroup(group, r);
    }
    case 'leave': {
      const p = c.party;
      if (p && c.room && c.room.state === 'wait') {
        if (p.leader === c.id) {
          const rm = c.room;
          for (const x of p.members.slice()) if (x.room === rm) { leaveRoom(x); if (x !== c) send(x, { t: 'rleft' }); }
          return;
        }
        return leaveParty(c);
      }
      return leaveRoom(c);
    }
    case 'pinvite': {
      if (!me.friends.includes(String(m.id))) return err(c, 'not_friend');
      const tc = online.get(String(m.id));
      if (!tc) return err(c, 'offline');
      if (tc.room) return err(c, 'busy');
      if (tc.party) return err(c, 'in_party');
      if (c.room) return err(c, 'busy');
      let p = c.party;
      if (p && p.leader !== c.id) return err(c, 'not_leader');
      const mode = validMode(m.mode);
      if (!p) p = newParty(c, (mode && mode !== 'solo') ? mode : 'duo');
      else if (mode && mode !== 'solo' && mode !== p.mode && p.members.length <= TEAM_SIZE[mode]) p.mode = mode;
      if (p.mode === 'solo') p.mode = 'duo';
      if (p.members.length >= TEAM_SIZE[p.mode]) return err(c, 'party_full');
      pushParty(p);
      send(tc, { t: 'pinvite', from: pub(me.id), party: p.code, mode: p.mode });
      return send(c, { t: 'ok', code: 'invited', name: db.players[tc.id].name });
    }
    case 'pjoin': {
      const p = parties.get(String(m.party || '').toUpperCase());
      if (!p) return err(c, 'party_gone');
      if (c.party === p) return;
      if (c.room) return err(c, 'busy');
      if (p.members.length >= TEAM_SIZE[p.mode]) return err(c, 'party_full');
      if (p.members.some(x => x.room)) return err(c, 'busy');
      if (c.party) leaveParty(c);
      p.members.push(c); c.party = p;
      return pushParty(p);
    }
    case 'pleave': return leaveParty(c);
    case 'pmode': {
      const p = c.party, mode = validMode(m.mode);
      if (!p || !mode) return;
      if (p.leader !== c.id) return err(c, 'not_leader');
      if (p.members.some(x => x.room)) return err(c, 'busy');
      if (p.members.length > TEAM_SIZE[mode]) return err(c, 'party_big');
      p.mode = mode;
      return pushParty(p);
    }
    case 'join': {
      const r = rooms.get(String(m.room || '').toUpperCase());
      if (!r) return err(c, 'room_gone');
      return void joinRoom(c, r);
    }
    case 'invite': {
      if (!me.friends.includes(String(m.id))) return err(c, 'not_friend');
      const tc = online.get(String(m.id));
      if (!tc) return err(c, 'offline');
      if (tc.room && tc.room.state !== 'wait') return err(c, 'busy');
      let r = c.room;
      if (!r || r.state !== 'wait') { r = newRoom(true); if (!joinRoom(c, r)) return; }
      send(tc, { t: 'invite', from: pub(me.id), room: r.code });
      return send(c, { t: 'ok', code: 'invited', name: db.players[tc.id].name });
    }
    case 'rstart': {
      const r = c.room;
      if (!r || r.state !== 'wait' || r.leader !== c.id) return;
      if (r.members.length < MIN_PLAYERS) return err(c, 'need_players');
      clearTimeout(r.timer);
      return startMatch(r);
    }
    default: return gameMsg(c, m);
  }
}

/* ---------- servidor HTTP + WebSocket ---------- */
const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') { res.writeHead(200); return res.end('ok'); }
  if (url === '/stats') {
    res.writeHead(200, { 'content-type': 'application/json' });
    return res.end(JSON.stringify({ online: online.size, rooms: rooms.size, players: Object.keys(db.players).length }));
  }
  if (url === '/' || url === '/index.html') {
    return fs.readFile(GAME_FILE, (e, d) => {
      if (e) { res.writeHead(404); return res.end('Coloque o jogo em public/index.html'); }
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
      res.end(d);
    });
  }
  const ST = { '/manifest.json': 'application/manifest+json', '/sw.js': 'text/javascript', '/icon-192.png': 'image/png', '/icon-512.png': 'image/png' };
  if (ST[url]) {
    return fs.readFile(path.join(__dirname, url.slice(1)), (e, d) => {
      if (e) { res.writeHead(404); return res.end('404'); }
      res.writeHead(200, { 'content-type': ST[url], 'cache-control': url === '/sw.js' ? 'no-cache' : 'public, max-age=3600' });
      res.end(d);
    });
  }
  res.writeHead(404); res.end('404');
});
const wss = new WebSocketServer({
  server, path: '/ws', maxPayload: 4096,
  verifyClient: info => !ORIGINS.length || ORIGINS.includes(info.origin)
});
wss.on('connection', ws => {
  const c = { ws, id: null, room: null, skin: 'rec', lvl: 1, n: 0 };
  const flood = setInterval(() => { c.n = 0; }, 1000);
  ws.on('pong', () => { ws._dead = false; });
  ws.on('message', d => {
    if (++c.n > 400) { if (c.n > 2000) ws.terminate(); return; }
    let m; try { m = JSON.parse(d); } catch (e) { return; }
    try { handle(c, m); } catch (e) { console.error('erro', e); }
  });
  ws.on('close', () => {
    clearInterval(flood);
    if (c.id) {
      leaveRoom(c); leaveParty(c);
      if (online.get(c.id) === c) { online.delete(c.id); presence(c.id); }
    }
  });
  ws.on('error', () => {});
});
setInterval(() => {
  for (const ws of wss.clients) {
    if (ws._dead) { ws.terminate(); continue; }
    ws._dead = true; try { ws.ping(); } catch (e) {}
  }
}, 25000);
server.listen(PORT, () => console.log('Zona Final 3D online na porta ' + PORT));
