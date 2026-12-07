const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8080;
const HEARTBEAT_MS = 25_000;
const ROOM_GRACE_MS = 5 * 60_000;

const rooms = new Map();

function generateRoomCode() {
  let code;
  do {
    code = String(Math.floor(1000 + Math.random() * 9000));
  } while (rooms.has(code));
  return code;
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function broadcastRoomState(roomCode) {
  const room = rooms.get(roomCode);
  if (!room) return;
  const activeSlots = Array.from(room.members.keys()).sort((a, b) => a - b);
  const msg = JSON.stringify({ type: 'room_state', roomCode, activeSlots });
  for (const client of room.members.values()) {
    if (client.readyState === WebSocket.OPEN) client.send(msg);
  }
}

function leaveCurrentRoom(ws) {
  const { roomCode, slot } = ws.meta;
  if (!roomCode || !slot) return;

  const room = rooms.get(roomCode);
  if (room && room.members.get(slot) === ws) {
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

// Cổng HTTP kiểm tra trạng thái để máy chủ trên mạng (Render) luôn báo Live
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Bo Dam Doan Xe Server dang hoat dong');
});

const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.meta = { roomCode: null, slot: null, deviceId: null };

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
        for (const [memberSlot, client] of room.members.entries()) {
          if (memberSlot !== slot && client.readyState === WebSocket.OPEN) {
            client.send(buf, { binary: true });
          }
        }
      } else {
        const targetClient = room.members.get(targetSlot);
        if (targetClient && targetClient.readyState === WebSocket.OPEN) {
          targetClient.send(buf, { binary: true });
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
      const slot = Number(msg.slot) || 1;
      const room = { members: new Map([[slot, ws]]), cleanupTimer: null };
      rooms.set(code, room);
      ws.meta = { roomCode: code, slot, deviceId: msg.deviceId || null };
      sendJson(ws, { type: 'joined', roomCode: code, slot });
      broadcastRoomState(code);
      return;
    }

    if (msg.type === 'join_room') {
      const code = String(msg.roomCode || '').trim();
      const slot = Number(msg.slot);
      const room = rooms.get(code);

      if (!room) return sendJson(ws, { type: 'error', reason: 'ROOM_NOT_FOUND' });
      if (!slot || slot < 1 || slot > 8) return sendJson(ws, { type: 'error', reason: 'INVALID_SLOT' });

      const existing = room.members.get(slot);
      if (existing && existing !== ws && existing.readyState === WebSocket.OPEN) {
        if (msg.deviceId && existing.meta.deviceId === msg.deviceId) {
          existing.terminate();
        } else {
          return sendJson(ws, { type: 'error', reason: 'SLOT_TAKEN' });
        }
      }

      if (room.cleanupTimer) {
        clearTimeout(room.cleanupTimer);
        room.cleanupTimer = null;
      }

      leaveCurrentRoom(ws);
      room.members.set(slot, ws);
      ws.meta = { roomCode: code, slot, deviceId: msg.deviceId || null };
      sendJson(ws, { type: 'joined', roomCode: code, slot });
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
  console.log(`Intercom Relay Server đang chạy tại cổng ${PORT}`);
});