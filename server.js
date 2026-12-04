/* Los Santos Mobile — игровой сервер реального времени (WebSocket).
   Без внешних библиотек: нужен только Node.js 18+.
   Принимает позиции игроков и сразу пересылает всем остальным (~12 раз в секунду).
   Аккаунты и сохранения остаются на сайте (api.php): сервер лишь спрашивает у него, настоящий ли ключ входа. */
'use strict';
const http = require('http'), crypto = require('crypto');

const PORT = +process.env.PORT || 4076;
const API = process.env.API_URL || '';          // например https://whg129908.samp.date/game/api.php
const NICK = /^[A-Za-zА-Яа-яЁё0-9_]{3,14}$/;
const KIND = /^[a-z0-9_]{0,12}$/, RD = /^[\p{L}0-9_]{0,16}$/u;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MODES = new Set(['foot', 'car', 'pass', 'dead']);
const players = new Map();                      // ник (нижний регистр) -> клиент
const okCache = new Map();                      // «ник|ключ» -> до какого времени ключ считается проверенным

/* ---------- кадры WebSocket ---------- */
function frame(op, payload) {
  const len = payload.length;
  let h;
  if (len < 126) h = Buffer.from([0x80 | op, len]);
  else if (len < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(len, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([h, payload]);
}
const textFrame = s => frame(0x1, Buffer.from(s));

class Client {
  constructor(socket) {
    this.socket = socket; this.buf = Buffer.alloc(0); this.frag = null;
    this.id = null; this.nick = ''; this.auth = false; this.last = null; this.lastS = 0; this.seen = Date.now(); this.dead = false;
  }
  raw(b) { if (this.dead) return; if (this.socket.writableLength > 1e6) return this.kill(); try { this.socket.write(b); } catch (e) { this.kill(); } }
  send(obj) { this.raw(textFrame(JSON.stringify(obj))); }
  close(code = 1000) { if (this.dead) return; const p = Buffer.alloc(2); p.writeUInt16BE(code); this.raw(frame(0x8, p)); setTimeout(() => this.kill(), 200); }
  kill() {
    if (this.dead) return; this.dead = true;
    try { this.socket.destroy(); } catch (e) {}
    if (this.id && players.get(this.id) === this) { players.delete(this.id); broadcast(JSON.stringify({ t: 'x', id: this.id }), null); }
  }
  feed(chunk) {
    this.buf = Buffer.concat([this.buf, chunk]);
    for (;;) {
      const b = this.buf; if (b.length < 2) return;
      const fin = !!(b[0] & 0x80), op = b[0] & 0x0f, masked = !!(b[1] & 0x80); let len = b[1] & 0x7f, off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) return; const big = b.readBigUInt64BE(2); if (big > 65536n) return this.close(1009); len = Number(big); off = 10; }
      if (len > 65536 || !masked) return this.close(1002);
      if (b.length < off + 4 + len) return;
      const mask = b.subarray(off, off + 4), data = Buffer.from(b.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < data.length; i++) data[i] ^= mask[i & 3];
      this.buf = b.subarray(off + 4 + len);
      this.seen = Date.now();
      if (op === 0x8) return this.close(1000);
      if (op === 0x9) { this.raw(frame(0xA, data)); continue; }
      if (op === 0xA) continue;
      if (op === 0x1 || op === 0x2) this.frag = fin ? null : [data];
      else if (op === 0x0 && this.frag) { this.frag.push(data); if (!fin) continue; }
      else continue;
      const whole = op === 0x0 ? Buffer.concat(this.frag) : data; if (fin) this.frag = null;
      if (whole.length) onMessage(this, whole.toString('utf8'));
    }
  }
}

function broadcast(text, except) {
  const f = textFrame(text);
  for (const c of players.values()) if (c !== except) c.raw(f);
}

/* ---------- проверка ключа входа через api.php ---------- */
async function verify(nick, token) {
  const key = nick.toLowerCase() + '|' + token, now = Date.now();
  if ((okCache.get(key) || 0) > now) return true;
  if (!API) { console.warn('API_URL не задан'); return false; }
  try {
    const r = await fetch(API, { method: 'POST', headers: { 'Content-Type': 'text/plain', 'User-Agent': 'Mozilla/5.0 (compatible; LSM-Realtime/1.0)' },
      body: JSON.stringify({ a: 'who', nick, token }), signal: AbortSignal.timeout(8000) });
    const txt = await r.text(); let j = null; try { j = JSON.parse(txt); } catch (e) {}
    if (j && j.ok) { okCache.set(key, now + 600000); if (okCache.size > 2000) okCache.clear(); return true; }
    console.warn('api.php не подтвердил ключ: HTTP', r.status, txt.slice(0, 150).replace(/\s+/g, ' '));
  } catch (e) { console.warn('api.php недоступен:', e.message); }
  return false;
}

const num = (v, lim) => { v = +v; return Number.isFinite(v) ? Math.max(-lim, Math.min(lim, Math.round(v * 100) / 100)) : 0; };

async function onMessage(c, text) {
  let m; try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  if (m.t === 'p') return c.send({ t: 'p', c: m.c });
  if (!c.auth) {
    if (m.t !== 'hello' || c.pending) return;
    const nick = String(m.nick || ''), token = String(m.token || '');
    if (!NICK.test(nick) || token.length > 120) return c.close(4001);
    c.pending = true;
    const ok = await verify(nick, token);
    if (c.dead) return;
    if (!ok) { c.send({ t: 'err', e: 'token' }); return c.close(4001); }
    const id = nick.toLowerCase(), old = players.get(id);
    if (old && old !== c) { old.send({ t: 'err', e: 'dup' }); old.id = null; old.close(4002); }   // тот же ник зашёл с другого устройства
    c.auth = true; c.id = id; c.nick = nick; players.set(id, c);
    c.send({ t: 'welcome', id, online: players.size });
    for (const o of players.values()) if (o !== c && o.last) c.send(o.last);   // сразу показываем тех, кто уже в мире
    return;
  }
  if (m.t === 's') {
    const now = Date.now(); if (now - c.lastS < 30) return; c.lastS = now;
    if (!Number.isFinite(+m.x) || !Number.isFinite(+m.y) || !Number.isFinite(+m.z)) return;
    c.last = {
      t: 's', id: c.id, n: c.nick, m: MODES.has(m.m) ? m.m : 'foot',
      x: num(m.x, 20000), y: num(m.y, 2000), z: num(m.z, 20000), yaw: num(m.yaw, 10), h: num(m.h, 10), sp: num(m.sp, 500),
      k: KIND.test(String(m.k || '')) ? String(m.k || '') : '', sr: m.sr ? 1 : 0, w: Math.max(0, Math.min(6, (+m.w) | 0)), rd: RD.test(String(m.rd || '')) ? String(m.rd || '').toLowerCase() : ''
    };
    broadcast(JSON.stringify(c.last), c);
  }
}

/* ---------- HTTP + переход на WebSocket ---------- */
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8', 'Access-Control-Allow-Origin': '*' });
  res.end('LSM realtime ok · онлайн: ' + players.size);   // эту страницу можно пинговать, чтобы бесплатный хостинг не засыпал
});
server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers.upgrade).toLowerCase() !== 'websocket') return socket.destroy();
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  const c = new Client(socket);
  const t = setTimeout(() => { if (!c.auth) c.close(4000); }, 10000);   // не представился за 10 секунд — отключаем
  socket.on('data', d => { try { c.feed(d); } catch (e) { c.kill(); } });
  socket.on('close', () => { clearTimeout(t); c.kill(); });
  socket.on('error', () => c.kill());
});
/* раз в 15 секунд: пинг (держит соединение живым) и уборка молчащих */
setInterval(() => {
  const now = Date.now();
  for (const c of players.values()) { if (now - c.seen > 40000) c.kill(); else c.raw(frame(0x9, Buffer.alloc(0))); }
}, 15000);
server.listen(PORT, () => console.log('LSM realtime слушает порт', PORT, API ? '' : '(ВНИМАНИЕ: API_URL не задан — никто не сможет войти)'));
