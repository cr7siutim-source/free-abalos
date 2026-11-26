// Servidor multijugador de "Fuga en Sierra-Norte"
// Sirve index.html y retransmite mensajes entre los jugadores de una sala (WebSocket).
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 4;
const HOST_ONLY = new Set(['s', 'start', 'end', 'cap']); // mensajes que solo puede enviar el anfitrión

const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200); return res.end('ok'); }
  fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
    if (err) { res.writeHead(500); return res.end('index.html no encontrado'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server, maxPayload: 32 * 1024 });
const rooms = new Map(); // código -> { code, clients: Map(id -> ws), host, started, next }

const CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // sin 0/O/1/I para evitar confusiones
function newCode() {
  let c;
  do { c = ''; for (let i = 0; i < 5; i++) c += CHARS[Math.floor(Math.random() * CHARS.length)]; }
  while (rooms.has(c));
  return c;
}
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const broadcast = (room, o, except) => { for (const c of room.clients.values()) if (c !== except) send(c, o); };
const peersOf = (room, except) => [...room.clients.values()].filter(c => c !== except).map(c => ({ id: c.pid, idx: c.idx }));
function freeIdx(room) {
  const used = new Set([...room.clients.values()].map(c => c.idx));
  for (let i = 0; i < MAX_PLAYERS; i++) if (!used.has(i)) return i;
  return -1;
}
function enter(ws, room) {
  ws.room = room;
  ws.pid = room.next++;
  ws.idx = freeIdx(room);
  room.clients.set(ws.pid, ws);
}

wss.on('connection', ws => {
  ws.alive = true;
  ws.room = null;
  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;

    if (m.t === 'create' && !ws.room) {
      const room = { code: newCode(), clients: new Map(), host: null, started: false, next: 1 };
      rooms.set(room.code, room);
      enter(ws, room);
      room.host = ws.pid;
      return send(ws, { t: 'room', code: room.code, id: ws.pid, idx: ws.idx, host: true, peers: [] });
    }

    if (m.t === 'join' && !ws.room) {
      const room = rooms.get(String(m.code || '').trim().toUpperCase());
      if (!room) return send(ws, { t: 'err', msg: 'No existe ninguna sala con ese código.' });
      if (room.started) return send(ws, { t: 'err', msg: 'Esa partida ya ha comenzado.' });
      if (room.clients.size >= MAX_PLAYERS) return send(ws, { t: 'err', msg: 'La sala está llena (máx. 4 jugadores).' });
      enter(ws, room);
      send(ws, { t: 'room', code: room.code, id: ws.pid, idx: ws.idx, host: false, peers: peersOf(room, ws) });
      return broadcast(room, { t: 'peer', join: true, id: ws.pid, idx: ws.idx }, ws);
    }

    if (m.t === 'r' && ws.room) {
      const room = ws.room;
      if (HOST_ONLY.has(m.k) && ws.pid !== room.host) return;
      if (m.k === 'start') room.started = true;
      m.from = ws.pid;
      broadcast(room, m, ws);
    }
  });

  ws.on('close', () => {
    const room = ws.room;
    if (!room) return;
    room.clients.delete(ws.pid);
    if (room.clients.size === 0) { rooms.delete(room.code); return; }
    broadcast(room, { t: 'peer', join: false, id: ws.pid });
    if (room.host === ws.pid) { // el anfitrión se fue: el jugador más antiguo pasa a ser anfitrión
      const next = [...room.clients.values()].sort((a, b) => a.idx - b.idx)[0];
      room.host = next.pid;
      broadcast(room, { t: 'host', id: next.pid });
    }
  });
});

// Latido: evita conexiones muertas y mantiene vivo el WebSocket detrás del proxy de Render
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, () => console.log('Servidor escuchando en el puerto ' + PORT));
