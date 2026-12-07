const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8080;
const HEARTBEAT_MS = 25_000;
const ROOM_GRACE_MS = 5 * 60_000;
const MAX_MEMBERS_PER_ROOM = 250;

const rooms = new Map();

function generateRoomCode() {
  let code;
  do {
    code = String(Math.floor(1000 + Math.random() * 9000));
  } while (rooms.has(code));
  return code;
}

function allocateSlot(room) {
  for (let s = 1; s <= MAX_MEMBERS_PER_ROOM; s++) {
    if (!room.members.has(s)) return s;
  }
  return null;
}

function makeUniqueName(room, rawName, excludeSlot = null) {
  const base = String(rawName || '').trim().replace(/\s+/g, ' ').slice(0, 20) || 'Thành viên';
  const existingNames = new Set();
  for (const [slot, info] of room.members.entries()) {
    if (slot !== excludeSlot) {
      existingNames.add(info.name.toLowerCase());
    }
  }
  if (!existingNames.has(base.toLowerCase())) return base;
  let idx = 2;
  while (existingNames.has(`${base} ${idx}`.toLowerCase())) idx++;
  return `${base} ${idx}`;
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function broadcastRoomState(roomCode) {
  const room = rooms.get(roomCode);
  if (!room) return;
  const members = Array.from(room.members.entries())
    .sort((a, b) => a[0] - b[0])
    .map(([slot, info]) => ({ slot, name: info.name }));
  const msg = JSON.stringify({ type: 'room_state', roomCode, members });
  for (const info of room.members.values()) {
    if (info.ws.readyState === WebSocket.OPEN) info.ws.send(msg);
  }
}

function leaveCurrentRoom(ws) {
  const { roomCode, slot } = ws.meta;
  if (!roomCode || !slot) return;

  const room = rooms.get(roomCode);
  if (room && room.members.get(slot)?.ws === ws) {
    room.members.delete(slot);
    broadcastRoomState(roomCode);

    if (room.members.size === 0) {
      room.cleanupTimer = setTimeout(() => {
        const latest = rooms.get(roomCode);
        if (latest && latest.members.size === 0) rooms.delete(roomCode);
      }, ROOM_GRACE_MS);
    }
  }
  ws.meta.roomCode = null;
  ws.meta.slot = null;
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Bo Dam Doan Xe Server V2 dang hoat dong');
});

const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.meta = { roomCode: null, slot: null, name: null, deviceId: null };

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (data, isBinary) => {
    if (isBinary) {
      const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
      if (buf.length < 10) return;

      const { roomCode, slot } = ws.meta;
      if (!roomCode || !slot) return;
      const room = rooms.get(roomCode);
      if (!room) return;

      buf.writeUInt8(slot, 1);
      const targetSlot = buf.readUInt8(2);

      if (targetSlot === 0) {
        for (const [memberSlot, info] of room.members.entries()) {
          if (memberSlot !== slot && info.ws.readyState === WebSocket.OPEN) {
            info.ws.send(buf, { binary: true });
          }
        }
      } else {
        const targetInfo = room.members.get(targetSlot);
        if (targetInfo && targetInfo.ws.readyState === WebSocket.OPEN) {
          targetInfo.ws.send(buf, { binary: true });
        } else {
          sendJson(ws, { type: 'target_offline', targetSlot });
        }
      }
      return;
    }

    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      return;
    }

    if (msg.type === 'create_room') {
      leaveCurrentRoom(ws);
      const code = generateRoomCode();
      const slot = 1;
      const room = { members: new Map(), cleanupTimer: null };
      const name = makeUniqueName(room, msg.name);
      room.members.set(slot, { ws, name, deviceId: msg.deviceId || null });
      rooms.set(code, room);
      ws.meta = { roomCode: code, slot, name, deviceId: msg.deviceId || null };
      sendJson(ws, { type: 'joined', roomCode: code, slot, name });
      broadcastRoomState(code);
      return;
    }

    if (msg.type === 'join_room') {
      const code = String(msg.roomCode || '').trim();
      const room = rooms.get(code);
      if (!room) return sendJson(ws, { type: 'error', reason: 'ROOM_NOT_FOUND' });

      if (room.cleanupTimer) {
        clearTimeout(room.cleanupTimer);
        room.cleanupTimer = null;
      }

      leaveCurrentRoom(ws);

      // Nếu cùng 1 máy bị rớt sóng nối lại -> giữ nguyên số vị trí cũ
      let slot = null;
      if (msg.deviceId) {
        for (const [existingSlot, info] of room.members.entries()) {
          if (info.deviceId === msg.deviceId) {
            slot = existingSlot;
            if (info.ws !== ws && info.ws.readyState === WebSocket.OPEN) {
              info.ws.terminate();
            }
            break;
          }
        }
      }

      if (slot === null) {
        slot = allocateSlot(room);
      }
      if (slot === null) {
        return sendJson(ws, { type: 'error', reason: 'ROOM_FULL' });
      }

      const name = makeUniqueName(room, msg.name, slot);
      room.members.set(slot, { ws, name, deviceId: msg.deviceId || null });
      ws.meta = { roomCode: code, slot, name, deviceId: msg.deviceId || null };
      sendJson(ws, { type: 'joined', roomCode: code, slot, name });
      broadcastRoomState(code);
      return;
    }

    if (msg.type === 'leave_room') {
      leaveCurrentRoom(ws);
    }
  });

  ws.on('close', () => leaveCurrentRoom(ws));
  ws.on('error', () => leaveCurrentRoom(ws));
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      leaveCurrentRoom(ws);
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, HEARTBEAT_MS);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Intercom Relay Server V2 đang chạy tại cổng ${PORT}`);
});
