const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const rooms = new Map(); // id -> {name, pin, members: Map, sharer, fails, lockUntil}
const MAX = 4;

const server = http.createServer((req, res) => {
  fs.readFile(path.join(__dirname, 'public', 'index.html'), (err, data) => {
    res.writeHead(err ? 500 : 200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(err ? 'Missing public/index.html' : data);
  });
});
const wss = new WebSocketServer({ server, maxPayload: 100000 });
const send = (ws, msg) => ws.readyState === 1 && ws.send(JSON.stringify(msg));
const list = () => [...rooms].map(([id, r]) => ({ id, name: r.name, locked: !!r.pin, count: r.members.size }));
const pushList = () => wss.clients.forEach(c => !c.room && send(c, { type: 'rooms', rooms: list() }));
const all = (room, msg, except) => room.members.forEach((m, id) => id !== except && send(m, msg));

function join(ws, id, name) {
  const room = rooms.get(id);
  ws.room = id; ws.name = String(name || 'Guest').slice(0, 20); ws.id = Math.random().toString(36).slice(2, 10);
  const peers = [...room.members].map(([pid, m]) => ({ id: pid, name: m.name }));
  room.members.set(ws.id, ws);
  send(ws, { type: 'joined', id: ws.id, room: room.name, code: id, peers, sharer: room.sharer });
  pushList();
}
function leave(ws) {
  const room = rooms.get(ws.room);
  ws.room = null;
  if (!room) return;
  room.members.delete(ws.id);
  if (room.sharer === ws.id) { room.sharer = null; all(room, { type: 'share', sharer: null }); }
  all(room, { type: 'left', id: ws.id });
  if (!room.members.size) for (const [k, v] of rooms) if (v === room) rooms.delete(k);
  pushList();
}

wss.on('connection', ws => {
  send(ws, { type: 'rooms', rooms: list() });
  ws.on('error', () => {});
  ws.on('close', () => leave(ws));
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;
    const fail = text => send(ws, { type: 'error', text });
    const room = rooms.get(ws.room);
    if (m.type === 'create' && !room) {
      const pin = m.private ? String(m.pin) : null;
      if (m.private && !/^\d{4}$/.test(pin)) return fail('Password must be exactly 4 digits.');
      const id = Math.random().toString(36).slice(2, 8);
      rooms.set(id, { name: String(m.room || 'Room').slice(0, 30), pin, members: new Map(), sharer: null, fails: 0, lockUntil: 0 });
      join(ws, id, m.name);
    } else if (m.type === 'join' && !room) {
      const r = rooms.get(m.id);
      if (!r) return fail('That room has closed.');
      if (r.members.size >= MAX) return fail('Room is full.');
      if (r.pin) {
        if (Date.now() < r.lockUntil) return fail('Too many wrong tries. Wait 1 minute.');
        if (String(m.pin) !== r.pin) {
          if (++r.fails >= 5) { r.fails = 0; r.lockUntil = Date.now() + 60000; }
          return fail('Wrong password.');
        }
        r.fails = 0;
      }
      join(ws, m.id, m.name);
    } else if (room && m.type === 'signal') {
      const to = room.members.get(m.to);
      if (to) send(to, { type: 'signal', from: ws.id, name: ws.name, data: m.data });
    } else if (room && m.type === 'share') {
      if (m.on && room.sharer && room.sharer !== ws.id) return fail('Someone else is already sharing.');
      if (!m.on && room.sharer !== ws.id) return;
      room.sharer = m.on ? ws.id : null;
      all(room, { type: 'share', sharer: room.sharer });
    } else if (m.type === 'leave') { leave(ws); send(ws, { type: 'rooms', rooms: list() }); }
  });
});
server.listen(process.env.PORT || 3000, () => console.log('Open http://localhost:' + (process.env.PORT || 3000)));
