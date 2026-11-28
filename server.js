const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const PORT = process.env.PORT || 3000;

app.use(express.static(__dirname));

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

// rooms: roomName -> { pin: string, clients: Set<WebSocket>, state: any }
const rooms = new Map();

function getRoomsSummary() {
  const list = [];
  for (const [name, room] of rooms.entries()) {
    if (room.clients.size > 0) {
      list.push({
        name,
        players: room.clients.size,
        locked: Boolean(room.pin)
      });
    }
  }
  return list;
}

function broadcastRoomsList() {
  const payload = JSON.stringify({
    type: 'rooms_list',
    rooms: getRoomsSummary()
  });

  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  }
}

function sendRoomPlayersCount(room) {
  const payload = JSON.stringify({
    type: 'room_players',
    count: room.clients.size
  });

  for (const client of room.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  }
}

function removeClientFromCurrentRoom(ws) {
  if (!ws.roomName || !rooms.has(ws.roomName)) {
    ws.roomName = null;
    return false;
  }

  const prevName = ws.roomName;
  const room = rooms.get(prevName);
  room.clients.delete(ws);
  ws.roomName = null;

  if (room.clients.size === 0) {
    rooms.delete(prevName);
  } else {
    sendRoomPlayersCount(room);
  }

  return true;
}

wss.on('connection', (ws) => {
  ws.roomName = null;

  ws.send(JSON.stringify({
    type: 'rooms_list',
    rooms: getRoomsSummary()
  }));

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'get_rooms') {
      ws.send(JSON.stringify({
        type: 'rooms_list',
        rooms: getRoomsSummary()
      }));
      return;
    }

    if (msg.type === 'join_room') {
      const roomName = String(msg.room || '').trim();
      const pin = String(msg.pin || '').trim();

      if (!roomName) {
        ws.send(JSON.stringify({
          type: 'join_error',
          message: 'Введите название комнаты.'
        }));
        return;
      }

      const existingRoom = rooms.get(roomName);
      if (existingRoom && existingRoom.pin && existingRoom.pin !== pin) {
        ws.send(JSON.stringify({
          type: 'join_error',
          message: 'Неверный код комнаты.'
        }));
        return;
      }

      const changedRooms = removeClientFromCurrentRoom(ws);

      let room = rooms.get(roomName);
      if (!room) {
        room = {
          pin,
          clients: new Set(),
          state: null
        };
        rooms.set(roomName, room);
      }

      ws.roomName = roomName;
      room.clients.add(ws);

      ws.send(JSON.stringify({
        type: 'join_ok',
        room: roomName,
        locked: Boolean(room.pin),
        players: room.clients.size,
        state: room.state
      }));

      sendRoomPlayersCount(room);

      if (changedRooms || room.clients.size === 1) {
        broadcastRoomsList();
      } else {
        broadcastRoomsList();
      }
      return;
    }

    if (!ws.roomName || !rooms.has(ws.roomName)) return;
    const room = rooms.get(ws.roomName);

    if (msg.type === 'sync_state') {
      room.state = msg.state;
      const payload = JSON.stringify({
        type: 'sync_state',
        state: msg.state,
        room: ws.roomName
      });

      for (const client of room.clients) {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          client.send(payload);
        }
      }
      return;
    }

    if (msg.type === 'reset_game' || msg.type === 'new_game') {
      room.state = msg.state || null;
      const payload = JSON.stringify({
        type: msg.type,
        state: room.state,
        room: ws.roomName
      });

      for (const client of room.clients) {
        if (client.readyState === WebSocket.OPEN) {
          client.send(payload);
        }
      }
      return;
    }

    // Пересылка любых других комнатных сообщений (например, ходов или чата)
    const forwardPayload = JSON.stringify({
      ...msg,
      room: ws.roomName
    });

    for (const client of room.clients) {
      if (client !== ws && client.readyState === WebSocket.OPEN) {
        client.send(forwardPayload);
      }
    }
  });

  ws.on('close', () => {
    const removed = removeClientFromCurrentRoom(ws);
    if (removed) {
      broadcastRoomsList();
    }
  });
});

server.listen(PORT, () => {
  console.log(`Сервер запущен на http://localhost:${PORT}`);
});
