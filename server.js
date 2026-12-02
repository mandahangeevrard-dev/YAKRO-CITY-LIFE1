'use strict';
// Yakro City Life - serveur de jeu multijoueur (HTTP + WebSocket, aucune dépendance).
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');

const PORT = +process.env.PORT || 3000;
const MAX_PLAYERS = +process.env.MAX_PLAYERS || 100;
const MAX_PER_IP = +process.env.MAX_PER_IP || 5;
const TRUST_PROXY = process.env.TRUST_PROXY === '1';
const ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);
const TICK_MS = 100, AOI = 120, MAX_MSG = 8192;
// Deux dispositions possibles : dossier public/ (normal) ou tous les fichiers à plat à la racine (plus simple à envoyer depuis un téléphone).
const FLAT = !fs.existsSync(path.join(__dirname, 'public'));
const PUB = FLAT ? __dirname : path.join(__dirname, 'public');
const FLAT_OK = ['/index.html', '/net.js'];
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css', '.json': 'application/json', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.glb': 'model/gltf-binary', '.ico': 'image/x-icon' };
const NN = [5, 4, 3, 7, 4, 6, 6, 5, 3, 3, 3, 3, 3]; // nombre d'options d'apparence (voir le jeu)

const players = new Map(), ipCount = new Map();

// ---------- validation des données reçues des joueurs ----------
const num = (v, lo, hi) => { v = +v; return Number.isFinite(v) ? Math.max(lo, Math.min(hi, v)) : 0; };
const txt = (v, n) => String(v == null ? '' : v).replace(/[\u0000-\u001f\u007f<>]/g, ' ').trim().slice(0, n);
function cleanPresence(d) {
  d = d && typeof d === 'object' ? d : {};
  const a = Array.isArray(d.a) ? d.a : [];
  return {
    x: +num(d.x, -1000, 1000).toFixed(2), z: +num(d.z, -1000, 1000).toFixed(2), ry: +num(d.ry, -7, 7).toFixed(2),
    mv: d.mv ? 1 : 0, rn: d.rn ? 1 : 0, n: txt(d.n, 14) || 'Joueur', g: d.g === 'F' ? 'F' : 'H',
    c: /^#[0-9a-f]{6}$/i.test(d.c) ? d.c : '#2b2b2b',
    a: NN.map((n, i) => Math.max(0, Math.min(n - 1, (+a[i]) | 0))),
    loc: Number.isInteger(d.loc) && d.loc >= -1 && d.loc < 500 ? d.loc : -1,
  };
}
const bucket = (rate, burst) => { let t = burst, l = Date.now(); return () => { const n = Date.now(); t = Math.min(burst, t + (n - l) / 1000 * rate); l = n; if (t < 1) return false; t--; return true; }; };

// ---------- WebSocket minimal (RFC 6455) ----------
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
function frame(op, payload) {
  const n = payload.length; let h;
  if (n < 126) h = Buffer.from([0x80 | op, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, payload]);
}

class Conn {
  constructor(sock, ip) {
    this.s = sock; this.ip = ip; this.buf = Buffer.alloc(0); this.alive = true; this.closed = false;
    this.id = crypto.randomBytes(4).toString('hex'); this.pres = cleanPresence({}); this.ready = false; this.ver = 0;
    this.sent = new Map(); this.sentT = new Map(); this.bad = 0;
    this.okPres = bucket(30, 30); this.okChat = bucket(1.4, 3);
    ipCount.set(ip, (ipCount.get(ip) || 0) + 1); players.set(this.id, this);
    sock.on('data', d => this.onData(d)); sock.on('close', () => this.drop()); sock.on('error', () => this.drop());
    const snap = {};
    for (const p of players.values()) if (p !== this && p.ready) { snap[p.id] = p.pres; this.sent.set(p.id, p.ver); this.sentT.set(p.id, Date.now()); }
    this.send({ t: 'welcome', id: this.id, peers: snap });
  }
  raw(b) { if (this.closed) return; if (this.s.writableLength > 1 << 20) return this.close(1013); this.s.write(b); }
  send(o) { this.raw(frame(1, Buffer.from(JSON.stringify(o)))); }
  close(code) {
    if (!this.closed) { try { const b = Buffer.alloc(2); b.writeUInt16BE(code || 1000); this.s.write(frame(8, b)); this.s.end(); } catch (e) { } }
    this.drop();
  }
  drop() {
    if (this.closed) return; this.closed = true;
    if (players.get(this.id) === this) players.delete(this.id);
    const c = (ipCount.get(this.ip) || 1) - 1; if (c <= 0) ipCount.delete(this.ip); else ipCount.set(this.ip, c);
    if (this.ready) for (const p of players.values()) { p.sent.delete(this.id); p.sentT.delete(this.id); p.send({ t: 'state', u: {}, l: [this.id] }); }
    try { this.s.destroy(); } catch (e) { }
  }
  onData(d) {
    this.buf = Buffer.concat([this.buf, d]);
    if (this.buf.length > 4 * MAX_MSG) return this.close(1009);
    for (;;) {
      if (this.closed) return;
      const b = this.buf; if (b.length < 2) return;
      const fin = b[0] & 0x80, op = b[0] & 15, masked = b[1] & 0x80; let len = b[1] & 0x7f, off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) return; const L = b.readBigUInt64BE(2); if (L > BigInt(MAX_MSG)) return this.close(1009); len = Number(L); off = 10; }
      if (!masked) return this.close(1002);
      if (len > MAX_MSG) return this.close(1009);
      if (b.length < off + 4 + len) return;
      const mask = b.subarray(off, off + 4), data = Buffer.from(b.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < len; i++) data[i] ^= mask[i & 3];
      this.buf = b.subarray(off + 4 + len);
      this.alive = true;
      if (!fin || op === 0) return this.close(1003);
      if (op === 8) return this.close(1000);
      if (op === 9) { this.raw(frame(10, data)); continue; }
      if (op === 10) continue;
      if (op === 1) this.onMsg(data.toString('utf8'));
    }
  }
  onMsg(s) {
    let m; try { m = JSON.parse(s); } catch (e) { return this.strike(); }
    if (!m || typeof m !== 'object') return this.strike();
    if (m.t === 'pres') {
      if (!this.okPres()) return this.strike();
      this.pres = cleanPresence(m.d); this.ver++; this.ready = true;
    } else if (m.t === 'chat') {
      if (!this.ready) return;
      if (!this.okChat()) return this.strike();
      const t = txt(m.d && m.d.t, 120); if (!t) return;
      const out = { t: 'chat', peer: this.id, d: { t } };
      for (const p of players.values()) p.send(out);
    } else this.strike();
  }
  strike() { if (++this.bad > 60) this.close(1008); }
}

// ---------- diffusion des positions (10 fois par seconde) ----------
setInterval(() => {
  const now = Date.now();
  for (const r of players.values()) {
    const u = {}; let any = false;
    for (const p of players.values()) {
      if (p === r || !p.ready) continue;
      const seen = r.sent.get(p.id); if (seen === p.ver) continue;
      const near = p.pres.loc === r.pres.loc && Math.hypot(p.pres.x - r.pres.x, p.pres.z - r.pres.z) < AOI;
      if (seen === undefined || near || now - (r.sentT.get(p.id) || 0) > 1000) { u[p.id] = p.pres; r.sent.set(p.id, p.ver); r.sentT.set(p.id, now); any = true; }
    }
    if (any) r.send({ t: 'state', u });
  }
}, TICK_MS);

// ---------- détection des connexions mortes ----------
setInterval(() => {
  for (const p of players.values()) { if (!p.alive) { p.drop(); continue; } p.alive = false; p.raw(frame(9, Buffer.alloc(0))); }
}, 25000);

// ---------- HTTP : fichiers du jeu + santé ----------
const server = http.createServer((req, res) => {
  let p; try { p = decodeURIComponent(new URL(req.url, 'http://x').pathname); } catch (e) { res.writeHead(400); return res.end(); }
  if (p === '/healthz') { res.writeHead(200, { 'content-type': 'application/json' }); return res.end(JSON.stringify({ ok: true, players: players.size })); }
  if (p.endsWith('/')) p += 'index.html';
  if (FLAT && !FLAT_OK.includes(p)) { res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' }); return res.end('Introuvable'); }
  const f = path.join(PUB, path.normalize(p));
  if (!f.startsWith(PUB + path.sep)) { res.writeHead(403); return res.end(); }
  fs.readFile(f, (e, b) => {
    if (e) { res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' }); return res.end('Introuvable'); }
    res.writeHead(200, { 'content-type': MIME[path.extname(f)] || 'application/octet-stream', 'cache-control': 'no-cache', 'x-content-type-options': 'nosniff' });
    res.end(b);
  });
});
const deny = (s, c) => { try { s.end('HTTP/1.1 ' + c + ' Refused\r\nConnection: close\r\n\r\n'); } catch (e) { } s.destroy(); };
server.on('upgrade', (req, sock) => {
  try {
    if (new URL(req.url, 'http://x').pathname !== '/ws') return sock.destroy();
    const key = req.headers['sec-websocket-key'];
    if (!key || String(req.headers.upgrade).toLowerCase() !== 'websocket' || req.headers['sec-websocket-version'] !== '13') return deny(sock, 400);
    const o = req.headers.origin;
    if (o) { let ok = false; try { const h = new URL(o).host; ok = ORIGINS.length ? ORIGINS.includes(o) || ORIGINS.includes(h) : h === req.headers.host; } catch (e) { } if (!ok) return deny(sock, 403); }
    const ip = (TRUST_PROXY && String(req.headers['x-forwarded-for'] || '').split(',')[0].trim()) || req.socket.remoteAddress || '?';
    if (players.size >= MAX_PLAYERS || (ipCount.get(ip) || 0) >= MAX_PER_IP) return deny(sock, 503);
    const acc = crypto.createHash('sha1').update(key + GUID).digest('base64');
    sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
    sock.setNoDelay(true);
    new Conn(sock, ip);
  } catch (e) { sock.destroy(); }
});

server.listen(PORT, () => console.log('Yakro City Life : serveur prêt sur http://localhost:' + PORT));
const stop = () => { for (const p of players.values()) p.close(1001); server.close(() => process.exit(0)); setTimeout(() => process.exit(0), 2000); };
process.on('SIGTERM', stop); process.on('SIGINT', stop);
module.exports = { server };
