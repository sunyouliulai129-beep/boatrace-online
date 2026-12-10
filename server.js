// ボートレース オンライン：ページを配って、同じ合言葉の人どうしの位置をつなぐだけのサーバー
// 外部パッケージなし（Node.js だけで WebSocket を処理する）
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const PUB = path.join(__dirname, 'public');
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'application/javascript', '.png': 'image/png', '.css': 'text/css' };

const server = http.createServer((req, res) => {
  let p = decodeURIComponent((req.url || '/').split('?')[0]);
  if (p === '/' ) p = '/index.html';
  if (p === '/health') { res.writeHead(200); return res.end('ok'); }
  const f = path.normalize(path.join(PUB, p));
  if (!f.startsWith(PUB)) { res.writeHead(403); return res.end(); }
  fs.readFile(f, (err, data) => {
    if (err) { res.writeHead(404); return res.end('not found'); }
    res.writeHead(200, { 'Content-Type': TYPES[path.extname(f)] || 'application/octet-stream' });
    res.end(data);
  });
});

// ---------- WebSocket ----------
function sendFrame(sock, str) {
  if (sock.destroyed) return;
  const data = Buffer.from(str);
  let head;
  if (data.length < 126) head = Buffer.from([0x81, data.length]);
  else if (data.length < 65536) { head = Buffer.alloc(4); head[0] = 0x81; head[1] = 126; head.writeUInt16BE(data.length, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x81; head[1] = 127; head.writeBigUInt64BE(BigInt(data.length), 2); }
  sock.write(Buffer.concat([head, data]));
}
function sendCtrl(sock, op, payload = Buffer.alloc(0)) { if (!sock.destroyed) sock.write(Buffer.concat([Buffer.from([0x80 | op, payload.length]), payload])); }

const rooms = new Map(); // name -> Map(peer -> client)
function roomOf(c) { return c.room ? rooms.get(c.room) : null; }
function broadcast(room, msg, except) { const s = JSON.stringify(msg); for (const o of room.values()) if (o !== except) sendFrame(o.sock, s); }
function leave(c) {
  const r = roomOf(c); if (!r) return;
  r.delete(c.peer); broadcast(r, { t: 'left', peer: c.peer });
  if (!r.size) rooms.delete(c.room);
  c.room = null;
}
function onMessage(c, text) {
  let m; try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  if (m.t === 'join' && typeof m.room === 'string' && /^[a-z0-9][a-z0-9_.-]{0,47}$/.test(m.room)) {
    leave(c);
    if (!rooms.has(m.room)) rooms.set(m.room, new Map());
    const r = rooms.get(m.room);
    if (r.size >= 12) return sendFrame(c.sock, JSON.stringify({ t: 'full' }));
    c.room = m.room; c.presence = {}; r.set(c.peer, c);
    sendFrame(c.sock, JSON.stringify({ t: 'hello', peer: c.peer, peers: [...r.values()].map(o => ({ peer: o.peer, presence: o.presence })) }));
    broadcast(r, { t: 'p', peer: c.peer, presence: c.presence }, c);
  } else if (m.t === 'p' && m.patch && typeof m.patch === 'object') {
    const r = roomOf(c); if (!r) return;
    for (const k of Object.keys(m.patch)) { if (m.patch[k] === null) delete c.presence[k]; else c.presence[k] = m.patch[k]; }
    if (JSON.stringify(c.presence).length > 8000) { c.presence = {}; }
    broadcast(r, { t: 'p', peer: c.peer, presence: c.presence }, c);
  } else if (m.t === 'leave') leave(c);
}

server.on('upgrade', (req, sock) => {
  if ((req.url || '').split('?')[0] !== '/ws' || (req.headers.upgrade || '').toLowerCase() !== 'websocket') return sock.destroy();
  const key = req.headers['sec-websocket-key'];
  if (!key) return sock.destroy();
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = { sock, peer: crypto.randomBytes(8).toString('hex'), room: null, presence: {}, alive: true };
  let buf = Buffer.alloc(0), frag = [];
  sock.on('data', chunk => {
    buf = Buffer.concat([buf, chunk]);
    if (buf.length > 1 << 20) return sock.destroy();
    while (buf.length >= 2) {
      const fin = buf[0] & 0x80, op = buf[0] & 0x0f, masked = buf[1] & 0x80;
      let len = buf[1] & 0x7f, off = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (buf.length < 10) return; len = Number(buf.readBigUInt64BE(2)); off = 10; }
      const mk = masked ? 4 : 0;
      if (buf.length < off + mk + len) return;
      let payload = buf.slice(off + mk, off + mk + len);
      if (masked) { const mask = buf.slice(off, off + 4); payload = Buffer.from(payload); for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3]; }
      buf = buf.slice(off + mk + len);
      if (op === 0x8) { sendCtrl(sock, 0x8); return sock.end(); }
      if (op === 0x9) { sendCtrl(sock, 0xA, payload); continue; }
      if (op === 0xA) { c.alive = true; continue; }
      if (op === 0x1 || op === 0x0) { frag.push(payload); if (fin) { const t = Buffer.concat(frag).toString(); frag = []; onMessage(c, t); } }
    }
  });
  const bye = () => { leave(c); };
  sock.on('close', bye); sock.on('error', bye); sock.on('end', bye);
  c.timer = setInterval(() => { if (!c.alive) { clearInterval(c.timer); return sock.destroy(); } c.alive = false; sendCtrl(sock, 0x9); }, 25000);
  sock.on('close', () => clearInterval(c.timer));
});

server.listen(PORT, () => console.log('boatrace online on ' + PORT));
