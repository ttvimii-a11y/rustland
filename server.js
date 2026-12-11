// Rustland server: комнаты, общий мир (постройки + срубленные ресурсы), сигналинг WebRTC.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const MAX_PIECES = 6000;
const MAX_ROOMS = 20;
const MAX_PLAYERS = 32;

// Серверы (комнаты). У каждого свой мир, своё сохранение и свой множитель добычи.
// Чтобы добавить ещё один сервер — допиши строку сюда и в список серверов в index.html.
const ROOMS = {
  main: { label: 'x1', rate: 1 },
  x2:   { label: 'x2', rate: 2 }
};
const WIPE_KEY = process.env.WIPE_KEY || ''; // секрет для вайпа через браузер/curl

const rooms = new Map(); // name -> { clients:Map, pieces:Map, removed:Set, dirty:boolean }

function roomFile(name) { return path.join(DATA_DIR, 'world-' + name + '.json'); }
function getRoom(name) {
  let r = rooms.get(name);
  if (r) return r;
  if (rooms.size >= MAX_ROOMS) return null;
  const cfg = ROOMS[name] || ROOMS.main;
  r = { name, label: cfg.label, rate: cfg.rate, clients: new Map(), pieces: new Map(), removed: new Set(), dirty: false };
  try {
    const d = JSON.parse(fs.readFileSync(roomFile(name), 'utf8'));
    for (const p of d.pieces || []) if (p && p.id && p.plan) r.pieces.set(p.id, p);
    for (const id of d.removedNodes || []) r.removed.add(id);
  } catch (_) {}
  rooms.set(name, r);
  return r;
}
function saveRoom(r) {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    const tmp = roomFile(r.name) + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify({ pieces: [...r.pieces.values()], removedNodes: [...r.removed] }));
    fs.renameSync(tmp, roomFile(r.name));
    r.dirty = false;
  } catch (e) { console.error('save failed:', e.message); }
}
setInterval(() => { for (const r of rooms.values()) if (r.dirty) saveRoom(r); }, 10000);

const send = (ws, obj) => { if (ws.readyState === 1) { try { ws.send(JSON.stringify(obj)); } catch (_) {} } };
const broadcast = (room, obj, exceptId) => { for (const [id, c] of room.clients) if (id !== exceptId) send(c.ws, obj); };

function applyEvent(room, e) {
  if (!e || typeof e.kind !== 'string') return false;
  // Взрывы и установка зарядов только пересылаем игрокам, в мире не храним
  if (e.kind === 'explosion' || e.kind === 'bomb:plant') {
    for (const k of ['x', 'y', 'z']) if (!Number.isFinite(e[k])) return false;
    e.id = String(e.id || '').slice(0, 64); e.type = e.type === 'satchel' ? 'satchel' : 'c4';
    if (e.kind === 'explosion') { e.r = Math.max(0, Math.min(6, +e.r || 0)); e.dmg = Math.max(0, Math.min(1500, +e.dmg || 0)); }
    else e.fuse = Math.max(1, Math.min(12, +e.fuse || 10));
    return true;
  }
  switch (e.kind) {
    case 'piece:add': {
      const p = e.piece;
      if (!p || typeof p.id !== 'string' || !p.plan || typeof p.plan !== 'object') return false;
      if (!room.pieces.has(p.id) && room.pieces.size >= MAX_PIECES) return false;
      room.pieces.set(p.id, { id: p.id, plan: p.plan });
      break;
    }
    case 'piece:remove': room.pieces.delete(e.id); break;
    case 'piece:tier': {
      const p = room.pieces.get(e.id);
      if (!p || !Number.isInteger(e.tier)) return false;
      p.plan.tier = Math.max(0, Math.min(2, e.tier));
      break;
    }
    case 'door:update': {
      const p = room.pieces.get(e.id);
      if (!p) return false;
      if (e.door && p.plan.door) p.plan.door.open = !!e.door.open;
      if (e.lock && typeof e.lock === 'object') p.plan.lock = e.lock;
      break;
    }
    case 'node:set':
      if (typeof e.id !== 'string' && typeof e.id !== 'number') return false;
      if (e.alive) room.removed.delete(e.id); else room.removed.add(e.id);
      break;
    default: return false;
  }
  room.dirty = true;
  return true;
}

// Вайп: стираем постройки и возвращаем все срубленные ресурсы, игроки в комнате обновляются сразу.
function wipeRoom(name) {
  const r = getRoom(name);
  if (!r) return false;
  r.pieces.clear(); r.removed.clear();
  saveRoom(r);
  broadcast(r, { type: 'world:wipe' });
  return true;
}

const server = http.createServer((req, res) => {
  const text = (code, body) => { res.writeHead(code, { 'content-type': 'text/plain; charset=utf-8', 'access-control-allow-origin': '*' }); res.end(body); };
  if (req.url.startsWith('/wipe')) {
    let u; try { u = new URL(req.url, 'http://x'); } catch (_) { return text(400, 'bad url'); }
    if (!WIPE_KEY) return text(403, 'WIPE_KEY не задан в переменных окружения сервера');
    const a = Buffer.from(u.searchParams.get('key') || ''), b = Buffer.from(WIPE_KEY);
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return text(403, 'Неверный ключ');
    const target = u.searchParams.get('room') || '';
    const names = target === 'all' ? Object.keys(ROOMS) : (ROOMS[target] ? [target] : []);
    if (!names.length) return text(400, 'Укажи room=main, room=x2 или room=all');
    names.forEach(wipeRoom);
    return text(200, 'Вайп выполнен: ' + names.join(', '));
  }
  // Сервер сам отдаёт игру: открываешь ссылку сервиса — и играешь
  if (req.url === '/' || req.url === '/index.html' || req.url.startsWith('/?')) {
    try {
      const html = fs.readFileSync(path.join(__dirname, 'index.html'));
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
      return res.end(html);
    } catch (_) {}
  }
  if (req.url === '/' || req.url.startsWith('/health')) {
    const parts = Object.keys(ROOMS).map(k => { const r = rooms.get(k); return ROOMS[k].label + ': ' + (r ? r.clients.size : 0); });
    return text(200, 'Rustland server OK · игроков онлайн — ' + parts.join(' · '));
  }
  res.writeHead(404); res.end();
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 1024 * 1024 });
server.on('upgrade', (req, socket, head) => {
  let u; try { u = new URL(req.url, 'http://x'); } catch (_) { return socket.destroy(); }
  if (u.pathname !== '/ws') return socket.destroy();
  let name = (u.searchParams.get('room') || 'main').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 24) || 'main';
  if (!ROOMS[name]) name = 'main';
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, name));
});

wss.on('connection', (ws, roomName) => {
  const room = getRoom(roomName);
  if (!room) { send(ws, { type: 'server:error', message: 'Слишком много комнат' }); return ws.close(); }
  if (room.clients.size >= MAX_PLAYERS) { send(ws, { type: 'server:error', message: 'Комната заполнена' }); return ws.close(); }

  const id = crypto.randomUUID();
  let name = 'Игрок', joined = false, lastPong = Date.now(), tokens = 80, lastRefill = Date.now();

  ws.on('message', raw => {
    // защита от флуда: ~60 сообщений/сек в среднем
    const now = Date.now(); tokens = Math.min(80, tokens + (now - lastRefill) * 0.06); lastRefill = now;
    if (--tokens < 0) return;
    lastPong = now;
    let m; try { m = JSON.parse(raw); } catch (_) { return; }
    if (!m || typeof m.type !== 'string') return;

    if (m.type === 'hello') {
      if (joined) return;
      name = String(m.name || 'Игрок').replace(/[<>\u0000-\u001f]/g, '').slice(0, 18) || 'Игрок';
      joined = true;
      const players = [...room.clients].map(([pid, c]) => ({ id: pid, name: c.name }));
      room.clients.set(id, { ws, name });
      send(ws, { type: 'welcome', id, room: room.name, label: room.label, rate: room.rate, players, world: { pieces: [...room.pieces.values()], removedNodes: [...room.removed] } });
      broadcast(room, { type: 'peer:joined', id, name }, id);
      return;
    }
    if (!joined) return;
    if (m.type === 'world') {
      if (applyEvent(room, m.event)) broadcast(room, { type: 'world:event', event: m.event }, id);
    } else if (m.type === 'signal') {
      const to = room.clients.get(m.to);
      if (to && m.signal && typeof m.signal === 'object') send(to.ws, { type: 'signal', from: id, name, signal: m.signal });
    }
    // 'pong' — достаточно того, что lastPong обновлён
  });

  const leave = () => {
    if (!joined || !room.clients.delete(id)) return;
    broadcast(room, { type: 'peer:left', id });
    if (room.dirty) saveRoom(room);
  };
  ws.on('close', leave);
  ws.on('error', leave);
  ws._alive = () => Date.now() - lastPong < 90000;
});

// keepalive: клиент отвечает pong, Render видит входящий трафик
setInterval(() => {
  for (const ws of wss.clients) {
    if (ws._alive && !ws._alive()) { ws.terminate(); continue; }
    send(ws, { type: 'ping' });
  }
}, 20000);

function shutdown() { for (const r of rooms.values()) if (r.dirty) saveRoom(r); process.exit(0); }
process.on('SIGTERM', shutdown); process.on('SIGINT', shutdown);

server.listen(PORT, () => console.log('Rustland server on :' + PORT));
