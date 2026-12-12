'use strict';
/**
 * Rustland server
 *  - раздаёт игру из ./public (index.html)
 *  - WebSocket /ws?room=main|x2  — тот же протокол, что ждёт клиент в игре:
 *      client -> hello{name} | world{event} | signal{to,signal} | state{...} | pong
 *      server -> welcome | peer:joined | peer:left | signal | world:event | world:wipe | state | ping | server:error
 *  - хранит мир (постройки + срубленные ресурсы) на диске и восстанавливает после перезапуска
 *
 * Переменные окружения: PORT (3000), DATA_DIR (./data), MAX_PLAYERS (50), ADMIN_KEY (для /admin/wipe)
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = +process.env.PORT || 3000;
const DATA_DIR = path.resolve(process.env.DATA_DIR || path.join(__dirname, 'data'));
const PUBLIC_DIR = path.join(__dirname, 'public');
const ROOT_INDEX = path.join(__dirname, 'index.html');   // запасной вариант: index.html лежит рядом с server.js
const MAX_PLAYERS = +process.env.MAX_PLAYERS || 50;
const ADMIN_KEY = process.env.ADMIN_KEY || '';
const MAX_PIECES = 30000, MAX_NODES = 300000, MAX_PIECE_BYTES = 200000;

const ROOMS = {
  main: { label: 'x1', rate: 1 },
  x2:   { label: 'x2', rate: 2 },
};

fs.mkdirSync(DATA_DIR, { recursive: true });

/* ---------------- мир и комнаты ---------------- */
class Room {
  constructor(name, cfg) {
    this.name = name; this.label = cfg.label; this.rate = cfg.rate;
    this.clients = new Map();            // id -> client
    this.pieces = new Map();             // id -> {id, plan}
    this.removedNodes = new Set();       // id срубленных/добытых ресурсов
    this.file = path.join(DATA_DIR, `world-${name}.json`);
    this.dirty = false; this.timer = null;
    this.load();
  }
  load() {
    try {
      const j = JSON.parse(fs.readFileSync(this.file, 'utf8'));
      for (const p of j.pieces || []) if (p && p.id && p.plan) this.pieces.set(p.id, p);
      for (const id of j.removedNodes || []) this.removedNodes.add(id);
      log(`[${this.name}] мир загружен: построек ${this.pieces.size}, ресурсов убрано ${this.removedNodes.size}`);
    } catch (e) { if (e.code !== 'ENOENT') log(`[${this.name}] не удалось прочитать мир:`, e.message); }
  }
  snapshot() { return { pieces: [...this.pieces.values()], removedNodes: [...this.removedNodes] }; }
  markDirty() {
    this.dirty = true;
    if (!this.timer) this.timer = setTimeout(() => { this.timer = null; this.save(); }, 5000);
  }
  save() {
    if (!this.dirty) return;
    this.dirty = false;
    try {
      const tmp = this.file + '.tmp';
      fs.writeFileSync(tmp, JSON.stringify(this.snapshot()));
      fs.renameSync(tmp, this.file);
    } catch (e) { log(`[${this.name}] ошибка сохранения:`, e.message); this.dirty = true; }
  }
  broadcast(obj, exceptId) {
    const data = JSON.stringify(obj);
    for (const c of this.clients.values()) if (c.id !== exceptId && c.ready) send(c.ws, data);
  }
  wipe() {
    this.pieces.clear(); this.removedNodes.clear();
    this.dirty = true; this.save();
    this.broadcast({ type: 'world:wipe' });
  }
  /** Применяет событие мира. Возвращает true, если его нужно разослать остальным. */
  applyEvent(e) {
    if (!e || typeof e !== 'object' || typeof e.kind !== 'string') return false;
    const okId = (v) => typeof v === 'string' && v.length > 0 && v.length <= 96;
    const num = (...v) => v.every((x) => typeof x === 'number' && Number.isFinite(x));
    switch (e.kind) {
      case 'piece:add': {
        const p = e.piece;
        if (!p || !okId(p.id) || !p.plan || typeof p.plan !== 'object') return false;
        if (JSON.stringify(p).length > MAX_PIECE_BYTES) return false;
        if (!this.pieces.has(p.id) && this.pieces.size >= MAX_PIECES) return false;
        this.pieces.set(p.id, { id: p.id, plan: p.plan });
        this.markDirty(); return true;
      }
      case 'piece:remove':
        if (!okId(e.id)) return false;
        if (this.pieces.delete(e.id)) this.markDirty();
        return true;
      case 'piece:tier': {
        const p = this.pieces.get(e.id);
        if (!p || !Number.isInteger(e.tier) || e.tier < 0 || e.tier > 2) return false;
        p.plan.tier = e.tier; this.markDirty(); return true;
      }
      case 'door:update': {
        const p = this.pieces.get(e.id);
        if (!p) return false;
        if (e.door && typeof e.door === 'object' && p.plan.door) p.plan.door.open = !!e.door.open;
        if (e.lock === null) p.plan.lock = null;
        else if (e.lock && typeof e.lock === 'object' && JSON.stringify(e.lock).length < 1000) p.plan.lock = e.lock;
        this.markDirty(); return true;
      }
      case 'node:set': {
        if (!okId(e.id)) return false;
        if (e.alive) this.removedNodes.delete(e.id);
        else if (this.removedNodes.size < MAX_NODES) this.removedNodes.add(e.id);
        this.markDirty(); return true;
      }
      case 'bomb:plant':
      case 'explosion':
        return okId(String(e.id)) && num(e.x, e.y, e.z);   // только ретранслируем, не храним
      default: return false;
    }
  }
}
const rooms = Object.fromEntries(Object.entries(ROOMS).map(([k, v]) => [k, new Room(k, v)]));

function log(...a) { console.log(new Date().toISOString().replace('T', ' ').slice(0, 19), ...a); }
function send(ws, data) {
  if (ws.readyState === 1) { try { ws.send(typeof data === 'string' ? data : JSON.stringify(data)); } catch (_) {} }
}
const cleanName = (s) => String(s || 'Игрок').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, 18) || 'Игрок';

/* ---------------- HTTP: раздача игры ---------------- */
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.json': 'application/json', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.ico': 'image/x-icon',
  '.mp3': 'audio/mpeg', '.ogg': 'audio/ogg', '.wav': 'audio/wav', '.glb': 'model/gltf-binary', '.apk': 'application/vnd.android.package-archive' };
const cache = new Map();   // file -> {mtime, buf, gz, etag}

function getFile(file) {
  const st = fs.statSync(file);
  let c = cache.get(file);
  if (!c || c.mtime !== st.mtimeMs) {
    const buf = fs.readFileSync(file);
    const ext = path.extname(file).toLowerCase();
    const compressible = ['.html', '.js', '.css', '.json', '.svg'].includes(ext);
    c = { mtime: st.mtimeMs, buf, gz: compressible ? zlib.gzipSync(buf, { level: 9 }) : null,
      etag: '"' + crypto.createHash('md5').update(buf).digest('hex') + '"' };
    cache.set(file, c);
  }
  return c;
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  const p = decodeURIComponent(url.pathname);

  if (p === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ ok: true, online: Object.fromEntries(Object.entries(rooms).map(([k, r]) => [k, r.clients.size])) }));
  }
  if (p === '/admin/wipe') {
    if (!ADMIN_KEY || url.searchParams.get('key') !== ADMIN_KEY) { res.writeHead(403); return res.end('forbidden'); }
    const r = rooms[url.searchParams.get('room') || 'main'];
    if (!r) { res.writeHead(404); return res.end('no such room'); }
    r.wipe(); log(`[${r.name}] ВАЙП через /admin/wipe`);
    res.writeHead(200); return res.end('wiped ' + r.name);
  }

  let rel = p === '/' ? '/index.html' : p;
  let file = path.normalize(path.join(PUBLIC_DIR, rel));
  if (rel === '/index.html' && !fs.existsSync(file)) file = ROOT_INDEX;
  else if (!file.startsWith(PUBLIC_DIR + path.sep)) file = null;
  if (!file || !fs.existsSync(file) || !fs.statSync(file).isFile()) {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('Not found');
  }
  const c = getFile(file);
  const headers = { 'Content-Type': MIME[path.extname(file).toLowerCase()] || 'application/octet-stream', 'ETag': c.etag, 'Cache-Control': 'no-cache' };
  if (req.headers['if-none-match'] === c.etag) { res.writeHead(304, headers); return res.end(); }
  if (c.gz && /\bgzip\b/.test(req.headers['accept-encoding'] || '')) {
    res.writeHead(200, { ...headers, 'Content-Encoding': 'gzip', 'Vary': 'Accept-Encoding', 'Content-Length': c.gz.length });
    return res.end(req.method === 'HEAD' ? undefined : c.gz);
  }
  res.writeHead(200, { ...headers, 'Content-Length': c.buf.length });
  res.end(req.method === 'HEAD' ? undefined : c.buf);
});

/* ---------------- WebSocket ---------------- */
const wss = new WebSocketServer({ noServer: true, maxPayload: 512 * 1024, perMessageDeflate: false });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname !== '/ws') { socket.destroy(); return; }
  const room = rooms[url.searchParams.get('room') || 'main'];
  if (!room) { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, (ws) => onConnection(ws, room, req));
});

function onConnection(ws, room, req) {
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').toString().split(',')[0].trim();
  const c = { id: crypto.randomUUID(), name: 'Игрок', ws, ready: false, alive: true, msgs: 0, lastState: 0 };
  ws.on('pong', () => { c.alive = true; });

  const helloTimer = setTimeout(() => { if (!c.ready) ws.close(4000, 'hello timeout'); }, 10000);

  ws.on('message', (raw) => {
    c.alive = true;
    if (++c.msgs > 300) return;                         // лимит сообщений в секунду (сбрасывается таймером)
    let m; try { m = JSON.parse(raw.toString()); } catch (_) { return; }
    if (!m || typeof m.type !== 'string') return;

    if (m.type === 'hello') {
      if (c.ready) return;
      if (room.clients.size >= MAX_PLAYERS) { send(ws, { type: 'server:error', message: 'Сервер полон' }); return ws.close(1013, 'full'); }
      c.name = cleanName(m.name); c.ready = true; clearTimeout(helloTimer);
      const players = [...room.clients.values()].filter((o) => o.ready).map((o) => ({ id: o.id, name: o.name }));
      room.clients.set(c.id, c);
      send(ws, { type: 'welcome', id: c.id, room: room.name, label: room.label, rate: room.rate, world: room.snapshot(), players });
      room.broadcast({ type: 'peer:joined', id: c.id, name: c.name }, c.id);
      log(`[${room.name}] + ${c.name} (${ip}) · онлайн ${room.clients.size}`);
      return;
    }
    if (!c.ready) return;

    switch (m.type) {
      case 'world':
        if (room.applyEvent(m.event)) room.broadcast({ type: 'world:event', event: m.event, from: c.id }, c.id);
        break;
      case 'signal': {
        const t = room.clients.get(m.to);
        if (t && t.ready && m.signal && typeof m.signal === 'object') send(t.ws, { type: 'signal', from: c.id, name: c.name, signal: m.signal });
        break;
      }
      case 'state': {                                     // relay позиции (когда нет прямого WebRTC)
        const now = Date.now();
        if (now - c.lastState < 40 || room.clients.size < 2) break;
        if (![m.x, m.y, m.z, m.yaw].every((v) => typeof v === 'number' && Number.isFinite(v))) break;
        c.lastState = now;
        room.broadcast({ type: 'state', from: c.id, name: c.name, x: m.x, y: m.y, z: m.z, yaw: m.yaw }, c.id);
        break;
      }
      case 'pong': break;
    }
  });

  ws.on('close', () => {
    clearTimeout(helloTimer);
    if (c.ready && room.clients.get(c.id) === c) {
      room.clients.delete(c.id);
      room.broadcast({ type: 'peer:left', id: c.id });
      log(`[${room.name}] - ${c.name} · онлайн ${room.clients.size}`);
    }
  });
  ws.on('error', () => {});
  c.reset = setInterval(() => { c.msgs = 0; }, 1000);
  ws.on('close', () => clearInterval(c.reset));
}

// keepalive: JSON-ping (нужен клиенту) + ws-ping, убираем «мёртвые» соединения
setInterval(() => {
  for (const room of Object.values(rooms)) {
    for (const c of room.clients.values()) {
      if (!c.alive) { c.ws.terminate(); continue; }
      c.alive = false;
      send(c.ws, { type: 'ping' });
      try { c.ws.ping(); } catch (_) {}
    }
  }
}, 20000);

/* ---------------- запуск / остановка ---------------- */
server.listen(PORT, () => {
  log(`Rustland server: http://0.0.0.0:${PORT}  (мир сохраняется в ${DATA_DIR})`);
  const found = [path.join(PUBLIC_DIR, 'index.html'), ROOT_INDEX].find((f) => fs.existsSync(f));
  if (found) log('Игра: ' + found);
  else log('ВНИМАНИЕ: не найдена игра. Положи index.html в public/ или рядом с server.js. Файлы в ' + __dirname + ': ' + fs.readdirSync(__dirname).join(', '));
});
function shutdown() { for (const r of Object.values(rooms)) r.save(); process.exit(0); }
process.on('SIGINT', shutdown); process.on('SIGTERM', shutdown);
