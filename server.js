// RustLand: npm install && npm start. Для cron: GET /ping
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');

const ROOT = __dirname;
const file = path.join(ROOT, 'index.html');
const html = fs.readFileSync(file, 'utf8');
// правила построек и рейдов берутся из index.html, чтобы не расходиться с клиентом
const rules = html.match(/\/\* RULES \*\/([\s\S]*?)\/\* \/RULES \*\//)[1];
const { brule, bkey, bupkeep, REC } = new Function(rules + ';return{brule,bkey,bupkeep,REC}')();

// Три независимых мира. Старый world.json / Redis-ключ rustland мигрирует в X1.
const REALMS = ['x1', 'x2', 'x3'];
const worlds = Object.fromEntries(REALMS.map(id => [id, { B: Object.create(null), S: Object.create(null), raids: [], dirty: false }]));
const U = process.env.UPSTASH_REDIS_REST_URL, TK = process.env.UPSTASH_REDIS_REST_TOKEN;
const redis = async cmd => {
  const r = await fetch(U, { method: 'POST', headers: { Authorization: 'Bearer ' + TK }, body: JSON.stringify(cmd), signal: AbortSignal.timeout(10000) });
  if (!r.ok) throw new Error('Upstash ' + r.status);
  return (await r.json()).result;
};
function applyWorld(id, text) {
  if (!text) return;
  const w = typeof text === 'string' ? JSON.parse(text) : text;
  Object.assign(worlds[id].B, w.B || w); // старый world.json содержал только постройки
  Object.assign(worlds[id].S, w.S || {});
}
async function load() {
  for (const id of REALMS) {
    let t = null;
    if (U && TK) {
      t = await redis(['GET', 'rustland:' + id]);
      if (!t && id === 'x1') t = await redis(['GET', 'rustland']); // совместимость со старым ключом
    } else {
      const current = path.join(__dirname, 'world-' + id + '.json');
      try { t = fs.readFileSync(current, 'utf8'); }
      catch { if (id === 'x1') try { t = fs.readFileSync(path.join(__dirname, 'world.json'), 'utf8'); } catch {} }
    }
    applyWorld(id, t);
  }
}
async function save() {
  for (const id of REALMS) {
    const w = worlds[id];
    if (!w.dirty) continue;
    w.dirty = false;
    try {
      const t = JSON.stringify({ B: w.B, S: w.S });
      if (U && TK) await redis(['SET', 'rustland:' + id, t]);
      else fs.writeFileSync(path.join(__dirname, 'world-' + id + '.json'), t);
    } catch (e) { w.dirty = true; console.error('save ' + id, e.message); }
  }
}
setInterval(save, 30000);
for (const sig of ['SIGTERM', 'SIGINT']) process.on(sig, () => save().finally(() => process.exit()));

// Все файлы проекта лежат прямо в корне репозитория — без public/ и assets/.
// Дополнительные PNG/WAV можно положить рядом с index.html; вложенные папки не нужны.
const MIME = { '.png': 'image/png', '.wav': 'audio/wav' };
const server = http.createServer((req, res) => {
  let url; try { url = decodeURIComponent((req.url || '/').split('?')[0]); } catch { res.statusCode = 400; return res.end(); }
  if (url === '/ping') return res.end('ok');
  if (url === '/' || url === '/index.html') {
    res.setHeader('Content-Type', 'text/html; charset=utf-8');
    return res.end(html);
  }
  // Умеем отдавать WAV/PNG из корня, в том числе старые URL вида /assets/icons/x.png.
  if (url.startsWith('/assets/') || /\.(?:png|wav)$/i.test(url)) {
    const name = path.basename(url);
    if (!name || name === '.' || name === '..' || !/^[\w .()\-]+\.(?:png|wav)$/i.test(name)) { res.statusCode = 400; return res.end(); }
    const full = path.join(ROOT, name);
    return fs.readFile(full, (e, d) => {
      if (e) { res.statusCode = 404; return res.end(); }
      res.setHeader('Content-Type', MIME[path.extname(full).toLowerCase()] || 'application/octet-stream');
      res.setHeader('Cache-Control', 'public, max-age=86400');
      res.end(d);
    });
  }
  res.statusCode = 404; res.end();
});

const wss = new WebSocketServer({ server, maxPayload: 4096 });
const players = new Map(); // все подключения; каждое привязано ровно к одному миру
let nextId = 1;
const MAX_PLAYERS = 50;
const DMG = { ak: 34, tom: 25, rev: 32, rock: 15, axe: 15, pick: 15 };
const send = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));
const all = (realm, m, except) => { for (const p of players.values()) if (p.realm === realm && p !== except) send(p.ws, m); };
const view = (b, who) => b && { t: b.t, ex: b.ex, ez: b.ez, L: b.L, y: b.y, door: b.door, tier: b.tier,
  dt: b.dt, low: b.low, half: b.half, s: b.s, lock: b.lock, open: b.open, dmg: b.dmg || 0, ddmg: b.ddmg || 0, mine: b.owner === who };
const changed = (realm, keys) => {
  const w = worlds[realm]; w.dirty = true;
  for (const k of keys) for (const p of players.values()) if (p.realm === realm)
    send(p.ws, { t: 'bl', k, b: view(w.B[k], p.who) || null });
};
const near = (p, b, r) => p.s && Math.hypot(p.s.pos[0] - b.ex * 1.5, p.s.pos[2] - b.ez * 1.5) < r;
// шкаф: в радиусе 18 м строить могут только авторизованные
const SIZE = { cupboard: 24, lbox: 12, bbox: 30, sbag: 1, furnace: 6, wb1: 1, wb2: 1, wb3: 1, turret: 6, recycler: 6 };
// рейдблок: 5 минут в радиусе 30 м от взрыва постройки
const raided = (realm, x, z) => worlds[realm].raids.some(r => r.until > Date.now() && Math.hypot(r.x - x, r.z - z) < 30);
function raid(realm, x, z) {
  const w = worlds[realm]; w.raids = w.raids.filter(r => r.until > Date.now()); w.raids.push({ x, z, until: Date.now() + 300000 });
  for (const p of players.values()) if (p.realm === realm && p.s && Math.hypot(p.s.pos[0] - x, p.s.pos[2] - z) < 30) send(p.ws, { t: 'raid', s: 300 });
}
// команды чата: телепорт и обмен
const note = (p, text) => send(p.ws, { t: 'chat', name: 'Сервер', text });
const byName = (me, n) => [...players.values()].find(p => p !== me && p.realm === me.realm && p.name.toLowerCase() === n.toLowerCase());
const fresh = r => r && r.until > Date.now() && players.has(r.from.id) && r.from;
function tradeState(t) {
  for (const p of t.p) { const q = t.p.find(o => o !== p);
    send(p.ws, { t: 'trade', name: q.name, mine: t.offer[p.id], theirs: t.offer[q.id], ok: t.ok.has(p.id), okTheirs: t.ok.has(q.id) }); }
}
function tradeEnd(t, done) {
  for (const p of t.p) { const from = done ? t.p.find(o => o !== p) : p;
    for (const [k, n] of Object.entries(t.offer[from.id])) send(p.ws, { t: 'got', k, n });
    p.trade = null; send(p.ws, { t: 'trade', end: true }); note(p, done ? 'Обмен завершён' : 'Обмен отменён'); }
}
function command(me, text) {
  const [cmd, ...rest] = text.trim().split(/\s+/), arg = rest.join(' ');
  if (cmd === '/tpa') {
    const from = fresh(me.tpFrom); me.tpFrom = null;
    if (!from || !me.s) return note(me, 'Нет запросов на телепорт');
    note(me, 'Принято, телепорт через 5 секунд'); note(from, 'Запрос принят, телепорт через 5 секунд');
    return setTimeout(() => {
      if (!players.has(me.id) || !players.has(from.id) || !from.s) return;
      if ([me, from].some(p => raided(p.realm, p.s.pos[0], p.s.pos[2]))) return note(from, 'Телепорт отменён: рейдблок');
      send(from.ws, { t: 'tp', pos: me.s.pos });
    }, 5000);
  }
  if (cmd === '/trade' && arg.toLowerCase() === 'yes') {
    const from = fresh(me.tradeFrom); me.tradeFrom = null;
    if (!from || from.trade || me.trade) return note(me, 'Нет запросов на обмен');
    const t = { p: [from, me], offer: { [from.id]: {}, [me.id]: {} }, ok: new Set() };
    from.trade = me.trade = t; return tradeState(t);
  }
  if (cmd !== '/tpr' && cmd !== '/trade') return note(me, 'Команды: /tpr ник, /tpa, /trade ник, /trade yes');
  const to = byName(me, arg);
  if (!to) return note(me, 'Игрок не найден на этом сервере');
  to[cmd === '/tpr' ? 'tpFrom' : 'tradeFrom'] = { from: me, until: Date.now() + 30000 };
  note(me, 'Запрос отправлен игроку ' + to.name);
  note(to, me.name + (cmd === '/tpr' ? ' хочет телепортироваться к вам: /tpa' : ' предлагает обмен: /trade yes') + ' (30 сек)');
}
function trade(me, m) {
  const t = me.trade; if (!t) return;
  if (m.op === 'cancel') return tradeEnd(t);
  if (m.op === 'add' && typeof m.item === 'string' && /^[a-z0-9]{1,12}$/.test(m.item) && count(m.n)) {
    t.offer[me.id][m.item] = (t.offer[me.id][m.item] || 0) + count(m.n); t.ok.clear();
  } else if (m.op === 'ok') t.ok.add(me.id); else return;
  if (t.ok.size === 2) return tradeEnd(t, true);
  tradeState(t);
}
// шкаф, печка, переработчик, турель
const has = (s, k) => s.items.reduce((a, i) => a + (i[0] === k ? i[1] : 0), 0);
function add(s, k, n) { // n < 0 забирает
  for (let i = s.items.length; i-- && n < 0;) { const it = s.items[i]; if (it[0] !== k) continue; const t = Math.min(it[1], -n); it[1] -= t; n += t; if (!it[1]) s.items.splice(i, 1); }
  if (n > 0) { const it = s.items.find(i => i[0] === k); if (it) it[1] += n; else s.items.push([k, n]); }
}
const box = (realm, k) => { worlds[realm].dirty = true; for (const p of players.values()) if (p.realm === realm && p.open === k) send(p.ws, { t: 'box', k, items: worlds[realm].S[k].items }); };
const every = (ms, fn) => setInterval(() => { for (const id of REALMS) fn(id, worlds[id]); }, ms);
every(10000, (realm, { B, S }) => {
  const tcs = Object.entries(S).filter(([, s]) => s.id === 'cupboard');
  const { hit, gone } = bupkeep(B, tcs.map(([, s]) => ({ x: s.at[0], z: s.at[2], items: s.items, debt: s.debt || (s.debt = {}) })), 10);
  if (hit.length || gone.length) changed(realm, [...new Set([...hit, ...gone])]);
  for (const [k] of tcs) box(realm, k);
});
every(5000, (realm, { S }) => {
  for (const k in S) { const s = S[k];
    if (s.id === 'furnace' && has(s, 'wood') >= 5) {
      const ore = has(s, 'more') ? 'more' : has(s, 'sore') ? 'sore' : null; if (!ore) continue;
      const n = Math.min(10, has(s, ore)); add(s, 'wood', -5); add(s, ore, -n); add(s, ore === 'more' ? 'metal' : 'sulfur', n); box(realm, k);
    } else if (s.id === 'recycler') {
      const c = Object.keys(REC).find(c => has(s, c)); if (!c) continue;
      add(s, c, -1); add(s, 'scrap', REC[c][0]); add(s, 'metal', REC[c][1]); box(realm, k);
    } }
});
function blocked(B, a, c) {
  const list = Object.values(B).filter(q => Math.hypot(q.ex * 1.5 - a[0], q.ez * 1.5 - a[2]) < 23);
  for (let i = 1; i < 40; i++) {
    const x = a[0] + (c[0] - a[0]) * i / 40, y = a[1] + (c[1] - a[1]) * i / 40, z = a[2] + (c[2] - a[2]) * i / 40;
    for (const q of list) {
      const dx = Math.abs(x - q.ex * 1.5), dz = Math.abs(z - q.ez * 1.5), base = q.y + q.L * 3 - (q.low ? 1.5 : 0);
      if (q.t === 'w') { const along = q.ez % 2 === 0; if ((along ? dx : dz) < .25 && (along ? dz : dx) < 1.5 && y > base && y < base + (q.half ? 1.5 : 3) && !(q.door && q.open)) return true; }
      else if (dx < 1.5 && dz < 1.5 && y > base - .4 && y < base) return true;
    }
  }
  return false;
}
every(400, (realm, { B, S }) => {
  for (const k in S) { const s = S[k]; if (s.id !== 'turret' || !has(s, 'ammo')) continue;
    const eye = [s.at[0], s.at[1] + 1.1, s.at[2]];
    const friend = who => s.auth.includes(who) || Object.values(S).some(c => c.id === 'cupboard' && c.auth.includes(who) && Math.hypot(c.at[0] - s.at[0], c.at[2] - s.at[2]) < 18);
    for (const p of players.values()) {
      if (p.realm !== realm || !p.s || friend(p.who)) continue;
      const to = [p.s.pos[0], p.s.pos[1] + 1.1, p.s.pos[2]];
      if (Math.hypot(to[0] - eye[0], to[1] - eye[1], to[2] - eye[2]) > 20 || blocked(B, eye, to)) continue;
      add(s, 'ammo', -1); box(realm, k); all(realm, { t: 'tur', k, p: to }); send(p.ws, { t: 'hurt' }); damage(p, 8); break;
    } }
});
const locked = (realm, x, z, who) => Object.values(worlds[realm].S).some(s => s.id === 'cupboard' && !s.auth.includes(who) && Math.hypot(s.at[0] - x, s.at[2] - z) < 18);
const sview = (s, who) => s && { id: s.id, at: s.at, rot: s.rot, auth: s.auth.includes(who) };
const sync = (realm, k) => {
  const w = worlds[realm]; w.dirty = true;
  for (const p of players.values()) if (p.realm === realm) send(p.ws, { t: 'st', k, d: sview(w.S[k], p.who) || null });
};
const count = v => Number.isInteger(v) && v > 0 ? Math.min(v, 5000) : 0;
function store(me, m) {
  if (!me.s) return;
  const S = worlds[me.realm].S;
  const close = at => Math.hypot(me.s.pos[0] - at[0], me.s.pos[1] - at[1], me.s.pos[2] - at[2]) < 8;
  if ((m.op === 'place' || m.op === 'rm') && raided(me.realm, me.s.pos[0], me.s.pos[2])) {
    if (m.op === 'place' && Object.hasOwn(SIZE, m.id)) send(me.ws, { t: 'got', k: m.id, n: 1 });
    return send(me.ws, { t: 'no', text: 'Рейдблок' });
  }
  if (m.op === 'place') {
    const deny = text => { send(me.ws, { t: 'got', k: m.id, n: 1 }); send(me.ws, { t: 'no', text }); };
    if (!Object.hasOwn(SIZE, m.id)) return;
    if (!vec(m.at) || !close(m.at) || Object.keys(S).length >= 1000) return deny('Здесь нельзя поставить');
    if (locked(me.realm, m.at[0], m.at[2], me.who)) return deny('Чужая зона шкафа');
    const k = crypto.randomBytes(6).toString('hex');
    S[k] = { id: m.id, at: m.at, rot: Number.isFinite(m.rot) ? m.rot : 0, auth: [me.who], items: [] };
    return sync(me.realm, k);
  }
  const k = String(m.k), s = Object.hasOwn(S, k) ? S[k] : null;
  const item = typeof m.item === 'string' && /^[a-z0-9]{1,12}$/.test(m.item) ? m.item : null;
  if (!s || !close(s.at)) { if (m.op === 'put' && item && count(m.n)) send(me.ws, { t: 'got', k: item, n: count(m.n) }); return; }
  if (m.op === 'auth' && s.id === 'cupboard') { if (!s.auth.includes(me.who)) s.auth.push(me.who); return sync(me.realm, k); }
  if (m.op === 'rm') {
    if (s.items.length || !s.auth.includes(me.who)) return send(me.ws, { t: 'no', text: 'Нельзя забрать: не пусто или чужое' });
    delete S[k]; send(me.ws, { t: 'got', k: s.id, n: 1 }); return sync(me.realm, k);
  }
  if (m.op === 'put' && item) {
    let n = count(m.n); const max = count(m.max) || 1;
    for (const it of s.items) if (it[0] === item) { const a = Math.max(0, Math.min(n, max - it[1])); it[1] += a; n -= a; }
    while (n && s.items.length < SIZE[s.id]) { const a = Math.min(n, max); s.items.push([item, a]); n -= a; }
    if (n) send(me.ws, { t: 'got', k: item, n });
  } else if (m.op === 'take') {
    const it = s.items[m.i], n = it && it[0] === item ? Math.min(it[1], count(m.max)) : 0;
    if (n) { it[1] -= n; if (!it[1]) s.items.splice(m.i, 1); send(me.ws, { t: 'got', k: item, n }); }
  } else if (m.op !== 'open') return;
  if (m.op !== 'open') worlds[me.realm].dirty = true;
  // обновляем всех, кто стоит рядом с этим ящиком
  for (const p of players.values()) if (p.realm === me.realm && (p === me || p.open === k)) send(p.ws, { t: 'box', k, items: s.items });
  me.open = k;
}
const vec = a => Array.isArray(a) && a.length === 3 && a.every(Number.isFinite);
function damage(t, n) {
  t.hp -= n;
  if (t.hp <= 0) { t.hp = 100; send(t.ws, { t: 'die' }); }
}

wss.on('connection', ws => {
  let me = null;
  ws.on('message', data => {
    let m; try { m = JSON.parse(data); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (!me) {
      if (m.t !== 'join' || typeof m.token !== 'string' || m.token.length < 16) return;
      const realm = typeof m.server === 'string' ? m.server.toLowerCase() : 'x1';
      if (!REALMS.includes(realm)) { send(ws, { t: 'no', text: 'Неизвестный сервер. Выбери X1, X2 или X3.' }); return; }
      const online = [...players.values()].filter(p => p.realm === realm).length;
      if (online >= MAX_PLAYERS) { send(ws, { t: 'full', server: realm, online, maxPlayers: MAX_PLAYERS }); return; }
      const world = worlds[realm];
      me = { id: nextId++, ws, realm, hp: 100, s: null, hitAt: 0,
        name: String(m.name || 'Игрок').slice(0, 16),
        who: crypto.createHash('sha256').update(m.token).digest('hex') };
      players.set(me.id, me);
      const blocks = {};
      for (const k in world.B) blocks[k] = view(world.B[k], me.who);
      send(ws, { t: 'w', id: me.id, realm, maxPlayers: MAX_PLAYERS, blocks });
      for (const k in world.S) send(ws, { t: 'st', k, d: sview(world.S[k], me.who) });
      return;
    }
    const world = worlds[me.realm];
    const B = world.B;
    if (m.t === 's' && m.s && vec(m.s.pos)) {
      me.s = m.s;
      if (m.env > 0) damage(me, Math.min(m.env, 200));
    } else if (m.t === 'heal') me.hp = Math.min(100, me.hp + 25);
    else if (m.t === 'chat') {
      const text = String(m.text || '').slice(0, 120);
      if (text.startsWith('/')) command(me, text); else all(me.realm, { t: 'chat', name: me.name, text });
    } else if (m.t === 'trade') trade(me, m);
    else if (m.t === 'shot') all(me.realm, { t: 'shot', id: me.id, w: m.w }, me);
    else if (m.t === 'hit') {
      const t = players.get(m.id);
      if (!t || t.realm !== me.realm || t === me || !Object.hasOwn(DMG, m.w) || Date.now() - me.hitAt < 80) return;
      me.hitAt = Date.now();
      send(t.ws, { t: 'hurt' });
      damage(t, DMG[m.w] * (m.head ? 2 : 1));
    } else if (m.t === 'bomb') {
      const b = B[m.k];
      if (!b || !vec(m.p) || !near(me, b, 8)) return;
      all(me.realm, { t: 'bomb', p: m.p });
      setTimeout(() => {
        all(me.realm, { t: 'boom', p: m.p });
        if (B[m.k] === b) raid(me.realm, b.ex * 1.5, b.ez * 1.5);
        if (B[m.k] === b) changed(me.realm, brule(B, { op: 'boom', k: m.k, door: !!m.door }, null));
      }, 5000);
    } else if (m.t === 'st') store(me, m);
    else if (m.t === 'b') {
      if (!['place', 'up', 'door', 'lock', 'use', 'rm'].includes(m.op)) return;
      const target = m.op === 'place' ? m.q : B[m.k];
      if (!target || !near(me, target, 14)) return;
      if (m.op !== 'use' && locked(me.realm, target.ex * 1.5, target.ez * 1.5, me.who)) return send(ws, { t: 'no', text: 'Чужая зона шкафа' });
      if (m.op !== 'use' && raided(me.realm, target.ex * 1.5, target.ez * 1.5)) return send(ws, { t: 'no', text: 'Рейдблок' });
      const r = brule(B, m, me.who);
      if (r === 'code') return send(ws, { t: 'code', k: m.k });
      if (r.length) changed(me.realm, r);
    }
  });
  ws.on('close', () => { if (!me) return; if (me.trade) tradeEnd(me.trade); players.delete(me.id); });
});

setInterval(() => {
  for (const p of players.values()) {
    const list = [];
    for (const o of players.values()) if (o.realm === p.realm && o !== p && o.s) list.push([o.id, o.name, o.s]);
    send(p.ws, { t: 'p', hp: p.hp, list, online: [...players.values()].filter(o => o.realm === p.realm).length, maxPlayers: MAX_PLAYERS });
  }
}, 66);

load().then(() => server.listen(process.env.PORT || 3000, '0.0.0.0', () => console.log('RustLand X1/X2/X3: http://localhost:' + (process.env.PORT || 3000), U && TK ? '(Upstash)' : '(file)')))
  .catch(e => { console.error('Мир не загружен, старт отменён:', e.message); process.exit(1); });
