// Servidor online do "Faísca: Cidade" — salas com dono, PVP/PVE, dano entre jogadores, tempo lento forçado, efeitos, skins e mundo (inimigos/missões) compartilhados.
// Só usa módulos do próprio Node (nada para instalar).
// Local:       node server.js [porta]
// Hospedagem:  a porta vem da variável PORT (a hospedagem define); comando de início: node server.js
'use strict';
const http = require('http'), fs = require('fs'), os = require('os'), path = require('path'), crypto = require('crypto');
const PORT = +(process.env.PORT || process.argv[2] || 3000);
const MAXROOMS = 40, MAXCONN = 160, MAXPERIP = 8;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11', RID = /^r[a-z0-9]{4,10}$/;
const clients = new Map(), perIp = new Map(), rooms = new Map();
let nextId = 1, lobbyDirty = true;

const srv = http.createServer((req, res) => {
  const u = (req.url || '/').split('?')[0];
  if (u === '/' || u === '/index.html') {
    fs.readFile(path.join(__dirname, 'index.html'), (e, d) => {
      if (e) { res.writeHead(500); return res.end('index.html não encontrado ao lado do server.js'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(d);
    });
  } else if (u === '/ping' || u === '/healthz') { res.writeHead(200); res.end('ok'); }
  else { res.writeHead(404); res.end('404'); }
});

function frame(op, payload) {
  const b = Buffer.isBuffer(payload) ? payload : Buffer.from(payload), n = b.length; let h;
  if (n < 126) h = Buffer.from([0x80 | op, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, b]);
}
function send(c, obj) { if (c.sock.destroyed || !c.sock.writable) return; try { c.sock.write(frame(1, JSON.stringify(obj))); } catch (e) {} }

srv.on('upgrade', (req, sock) => {
  const ip = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim() || req.socket.remoteAddress || '?';
  if ((req.url || '').split('?')[0] !== '/ws' || !req.headers['sec-websocket-key'] || clients.size >= MAXCONN || (perIp.get(ip) || 0) >= MAXPERIP) { sock.destroy(); return; }
  const accept = crypto.createHash('sha1').update(req.headers['sec-websocket-key'] + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);
  perIp.set(ip, (perIp.get(ip) || 0) + 1);
  const c = { id: 'j' + (nextId++), ip, sock, buf: Buffer.alloc(0), room: null, lp: {}, nick: 'Jogador', hue: 200, x: 0, y: 0, a: 0, w: 0, alive: true, lastChat: 0, lastSlow: 0, lastHit: 0, lastLp: 0, lastFx: 0, fxW: 0, fxN: 0, lastG: 0, lastW: 0, posT: 0, f: null };
  clients.set(c.id, c);
  send(c, { t: 'hello', id: c.id }); lobbyDirty = true;
  sock.on('data', d => { c.buf = Buffer.concat([c.buf, d]); if (c.buf.length > 70000) return drop(c); parse(c); });
  sock.on('close', () => drop(c)); sock.on('error', () => drop(c));
  console.log('+ conectou', c.id, '(' + clients.size + ' online)');
});

function parse(c) {
  for (;;) {
    const b = c.buf; if (b.length < 2) return;
    const op = b[0] & 0x0f, masked = !!(b[1] & 0x80); let len = b[1] & 0x7f, off = 2;
    if (!masked) return drop(c);
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; const big = b.readBigUInt64BE(2); if (big > 65536n) return drop(c); len = Number(big); off = 10; }
    if (len > 65536) return drop(c);
    if (b.length < off + 4 + len) return;
    const mask = b.slice(off, off + 4), data = Buffer.from(b.slice(off + 4, off + 4 + len));
    for (let i = 0; i < data.length; i++) data[i] ^= mask[i & 3];
    c.buf = b.slice(off + 4 + len);
    if (op === 8) { try { c.sock.write(frame(8, Buffer.alloc(0))); } catch (e) {} return drop(c); }
    if (op === 9) { try { c.sock.write(frame(10, data)); } catch (e) {} continue; }
    if (op === 10) { c.alive = true; continue; }
    if (op === 1) { let m; try { m = JSON.parse(data.toString('utf8')); } catch (e) { continue; } if (m && typeof m === 'object') handle(c, m); }
  }
}

const num = (v, lim) => (typeof v === 'number' && isFinite(v) && Math.abs(v) < lim) ? v : null;
const cleanNick = v => String(v == null ? '' : v).replace(/[^\p{L}\p{N} _.\-]/gu, '').trim().slice(0, 14);
const cleanRoom = v => String(v == null ? '' : v).replace(/[^\p{L}\p{N} _.\-]/gu, '').replace(/\s+/g, ' ').trim().slice(0, 20);
const cleanTxt = v => String(v == null ? '' : v).replace(/[\u0000-\u001f\u007f-\u009f\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff]/g, '').trim().slice(0, 80);
const toRoom = (R, fn) => R.members.forEach(id => { const o = clients.get(id); if (o) fn(o); });

function handle(c, m) {
  const now = Date.now();
  if (m.t === 'lp' && m.d && typeof m.d === 'object') {            // presença do lobby (dados da sala que o dono publica)
    if (now - c.lastLp < 40) return; c.lastLp = now;
    const d = m.d, o = c.lp;
    if ('rid' in d) { if (d.rid === null) delete o.rid; else if (typeof d.rid === 'string' && RID.test(d.rid)) o.rid = d.rid; }
    if ('own' in d) { if (d.own === null) delete o.own; else if (d.own === 1) o.own = 1; }
    if ('rn' in d) { if (d.rn === null) delete o.rn; else o.rn = cleanRoom(d.rn); }
    if ('rx' in d) { if (d.rx === null) delete o.rx; else { const n = d.rx | 0; if (n >= 2 && n <= 8) o.rx = n; } }
    if ('rm' in d) { if (d.rm === null) delete o.rm; else if (d.rm === 'pvp' || d.rm === 'pve') o.rm = d.rm; }
    lobbyDirty = true;
  } else if (m.t === 'join') {
    if (typeof m.srv !== 'string' || !RID.test(m.srv)) return;
    if (c.room && c.room.id !== m.srv) leaveRoom(c);
    let R = rooms.get(m.srv);
    if (c.room && c.room === R) { send(c, { t: 'joined', srv: R.id, max: R.max, mode: R.mode }); return; }
    if (!R) {                                                         // só o dono cria a sala
      if (!(c.lp.own === 1 && c.lp.rid === m.srv && c.lp.rn) || rooms.size >= MAXROOMS) { send(c, { t: 'noroom', srv: m.srv }); return; }
      R = { id: m.srv, max: c.lp.rx || 8, mode: c.lp.rm || 'pve', ownerId: c.id, members: new Set() }; rooms.set(R.id, R);
      console.log('# sala criada', R.id, '"' + c.lp.rn + '"', R.mode, 'max', R.max);
    }
    if (R.members.size >= R.max) { send(c, { t: 'full', srv: R.id }); return; }
    R.members.add(c.id); c.room = R; send(c, { t: 'joined', srv: R.id, max: R.max, mode: R.mode }); lobbyDirty = true;
  } else if (m.t === 'leave') { leaveRoom(c); }
  else if (m.t === 'pos') {
    if (now - c.posT < 25) return; c.posT = now;
    const x = num(m.x, 2000), y = num(m.y, 2000), a = num(m.a, 100), w = num(m.w, 100);
    if (x !== null) c.x = x; if (y !== null) c.y = y; if (a !== null) c.a = a; if (w !== null) c.w = w | 0;
    if (m.nick !== undefined) c.nick = cleanNick(m.nick) || 'Jogador';
    const h = num(m.hue, 100000); if (h !== null) c.hue = ((h % 360) + 360) % 360;
    if (m.f && typeof m.f === 'object') {                             // estados para os outros verem rastro/imagens/raios do jogador
      const f = m.f, es = num(f.es, 2), fm = num(f.fm, 1000);
      c.f = { s: f.s ? 1 : 0, m: f.m ? 1 : 0, d: f.d ? 1 : 0, b: f.b ? 1 : 0, p: f.p ? 1 : 0, sl: f.sl ? 1 : 0,
        es: es === null ? 1 : Math.max(0, Math.min(1, es)), fm: fm === null ? 1 : Math.max(1, Math.min(100, fm)),
        k: (typeof f.k === 'string' && /^[a-z0-9]{1,12}$/.test(f.k)) ? f.k : 'faisca' };
    }
  } else if (m.t === 'ev' && c.room) {
    const R = c.room, d = (m.d && typeof m.d === 'object') ? m.d : {};
    if (m.k === 'chat') {
      if (now - c.lastChat < 400) return; const text = cleanTxt(d.t); if (!text) return; c.lastChat = now;
      toRoom(R, o => send(o, { t: 'ev', k: 'chat', id: c.id, d: { t: text } }));
    } else if (m.k === 'slow') {                                      // tempo lento: todos da sala (menos quem ativou) são afetados
      if (now - c.lastSlow < 150) return; c.lastSlow = now;
      let k = num(d.k, 2); if (k === null) k = 0.3; k = Math.max(0, Math.min(1, k));   // 0 = tempo totalmente parado (nível máximo)
      toRoom(R, o => { if (o !== c) send(o, { t: 'ev', k: 'slow', id: c.id, d: { on: d.on === 1 ? 1 : 0, k } }); });
    } else if (m.k === 'hit') {                                       // dano: só em sala PVP, só entre jogadores da mesma sala, perto e no mesmo mapa
      if (R.mode !== 'pvp' || now - c.lastHit < 80) return;
      const to = typeof d.to === 'string' ? clients.get(d.to) : null; const dm = num(d.d, 41);
      if (!to || to === c || to.room !== R || dm === null || dm < 1) return;
      if (to.w !== c.w || Math.hypot(to.x - c.x, to.y - c.y) > 36) return; c.lastHit = now;
      send(to, { t: 'ev', k: 'hit', id: c.id, d: { to: to.id, d: Math.round(dm) } });
    } else if (m.k === 'fx') {                                        // efeitos visuais: tiro, raio, explosão (só visual; o dano PVP continua no 'hit')
      if (now - c.fxW > 1000) { c.fxW = now; c.fxN = 0; } if (++c.fxN > 120) return;   // até 120 efeitos por segundo
      const K = d.k; if (K !== 'shot' && K !== 'zap' && K !== 'boom' && K !== 'ring') return;
      const o = { k: K, w: (num(d.w, 100) | 0) };
      ['x', 'y', 'vx', 'vy', 'fx', 'fy', 'R', 'life', 'm'].forEach(key => { const v = num(d[key], 3000); if (v !== null) o[key] = Math.round(v * 1000) / 1000; });
      if (d.pst === 1) o.pst = 1; if (d.big === 1) o.big = 1; if (d.en === 1) o.en = 1; if (d.bk === 'n' || d.bk === 'ice') o.bk = d.bk;
      if (K === 'ring' && typeof d.c === 'string' && /^#[0-9a-fA-F]{6}$/.test(d.c)) o.c = d.c;
      toRoom(R, other => { if (other !== c) send(other, { t: 'ev', k: 'fx', id: c.id, d: o }); });
    } else if (m.k === 'wld') {                                       // mundo (inimigos, crimes, missão): só o dono envia, vai para os convidados
      if (R.ownerId !== c.id || !m.d || typeof m.d !== 'object') return;
      if (now - c.lastW < 60) return; c.lastW = now;
      if (JSON.stringify(d).length > 30000) return;
      toRoom(R, o => { if (o !== c) send(o, { t: 'ev', k: 'wld', id: c.id, d }); });
    } else if (m.k === 'edmg' || m.k === 'mstep') {                   // convidado -> dono: dano em inimigo / avanço de missão
      if (R.ownerId === c.id) return;
      if (now - c.lastG < 8) return; c.lastG = now;
      const o = {};
      if (m.k === 'edmg') { const i = num(d.i, 1e9), n = num(d.n, 200); if (i === null || n === null || n <= 0) return; o.i = i | 0; o.n = Math.min(60, n); }
      else { const st = num(d.s, 10); if (st === null) return; o.s = st | 0; }
      const ow = clients.get(R.ownerId); if (ow) send(ow, { t: 'ev', k: m.k, id: c.id, d: o });
    } else if (m.k === 'ehit') {                                      // dono -> jogador: inimigo atacou ele
      if (R.ownerId !== c.id) return;
      const to = typeof d.to === 'string' ? clients.get(d.to) : null; if (!to || to === c || to.room !== R) return;
      const n = num(d.n, 200) || 0, fz = num(d.fz, 200) || 0;
      send(to, { t: 'ev', k: 'ehit', id: c.id, d: { to: to.id, n: Math.min(40, Math.round(n)), fz: Math.min(60, Math.round(fz)) } });
    } else if (m.k === 'roomclose') {
      if (R.ownerId !== c.id) return; closeRoom(R, c.id);
    }
  }
}
function closeRoom(R, byId) {
  R.members.forEach(id => { const o = clients.get(id); if (o) { o.room = null; send(o, { t: 'ev', k: 'roomclose', id: byId, d: {} }); send(o, { t: 'closed', srv: R.id }); } });
  R.members.clear(); rooms.delete(R.id); lobbyDirty = true; console.log('# sala fechada', R.id);
}
function leaveRoom(c) {
  const R = c.room; if (!R) return;
  if (R.ownerId === c.id) { closeRoom(R, c.id); return; }              // dono saiu: a sala fecha
  c.room = null; R.members.delete(c.id); if (!R.members.size) rooms.delete(R.id); lobbyDirty = true;
}
function drop(c) {
  if (!clients.has(c.id)) return; leaveRoom(c); clients.delete(c.id); lobbyDirty = true;
  const n = (perIp.get(c.ip) || 1) - 1; if (n > 0) perIp.set(c.ip, n); else perIp.delete(c.ip);
  try { c.sock.destroy(); } catch (e) {} console.log('- saiu', c.id, '(' + clients.size + ' online)');
}
function lobbyList() {
  const out = [];
  clients.forEach(c => {
    const lp = Object.assign({}, c.lp); if (c.room) lp.rid = c.room.id;
    const R = lp.rid ? rooms.get(lp.rid) : null;
    if (lp.own === 1 && R) { if (R.ownerId !== c.id) { delete lp.own; delete lp.rn; delete lp.rx; delete lp.rm; } else { lp.rx = R.max; lp.rm = R.mode; } }
    if (Object.keys(lp).length) out.push({ id: c.id, lp });
  });
  return out.slice(0, 160);
}
setInterval(() => { if (!lobbyDirty) return; lobbyDirty = false; const msg = { t: 'lobby', p: lobbyList() }; clients.forEach(c => send(c, msg)); }, 400);
setInterval(() => { lobbyDirty = true; }, 3000);
setInterval(() => {                                                    // 10x por segundo: posições de cada sala
  rooms.forEach(R => {
    const p = []; R.members.forEach(id => { const o = clients.get(id); if (o) p.push({ id: o.id, nick: o.nick, hue: o.hue, x: o.x, y: o.y, a: o.a, w: o.w, f: o.f, own: R.ownerId === o.id ? 1 : 0 }); });
    const msg = { t: 'snap', p }; toRoom(R, o => send(o, msg));
  });
}, 100);
setInterval(() => { clients.forEach(c => { if (!c.alive) return drop(c); c.alive = false; try { c.sock.write(frame(9, Buffer.alloc(0))); } catch (e) {} }); }, 15000);

srv.listen(PORT, '0.0.0.0', () => {
  console.log('\n=== Faísca: Cidade — servidor online ligado na porta ' + PORT + ' ===');
  console.log('Neste computador:  http://localhost:' + PORT);
  const ifs = os.networkInterfaces();
  Object.keys(ifs).forEach(n => ifs[n].forEach(i => { if (i.family === 'IPv4' && !i.internal) console.log('Na sua rede:       http://' + i.address + ':' + PORT); }));
  console.log('Em hospedagem, o endereço público (https://...) é o que a hospedagem mostrar.\n');
});
