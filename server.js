const express = require("express");
const http = require("http");
const path = require("path");
const { WebSocketServer, WebSocket } = require("ws");

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.static(__dirname));

app.get("/", (req, res) => {
  res.sendFile(path.join(__dirname, "index.html"));
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// rooms: Map<roomId, { clients: Set<WebSocket>, gameState: object | null }>
const rooms = new Map();

function getRoom(roomId) {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, {
      clients: new Set(),
      gameState: null
    });
  }
  return rooms.get(roomId);
}

function getTakenSides(room, excludeClient = null) {
  const taken = new Set();
  for (const client of room.clients) {
    if (client === excludeClient) continue;
    if (client.side === "top" || client.side === "bot") {
      taken.add(client.side);
    }
  }
  return taken;
}

function chooseSideForClient(room, preferredSide, client) {
  const taken = getTakenSides(room, client);
  const desired = preferredSide === "top" || preferredSide === "bot" ? preferredSide : "bot";

  if (!taken.has(desired)) {
    return desired;
  }
  if (desired === "bot" && !taken.has("top")) {
    return "top";
  }
  if (desired === "top" && !taken.has("bot")) {
    return "bot";
  }
  return "spectator";
}

function broadcastRoomState(roomId) {
  const room = rooms.get(roomId);
  if (!room) return;

  const payload = JSON.stringify({
    type: "state",
    roomId,
    state: room.gameState || {},
    players: {
      count: room.clients.size
    }
  });

  for (const client of room.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  }
}

function leaveCurrentRoom(ws) {
  const prevRoomId = ws.roomId;
  if (!prevRoomId || !rooms.has(prevRoomId)) {
    ws.roomId = null;
    ws.side = null;
    return;
  }

  const room = rooms.get(prevRoomId);
  room.clients.delete(ws);
  ws.roomId = null;
  ws.side = null;

  if (room.clients.size === 0) {
    rooms.delete(prevRoomId);
  } else {
    broadcastRoomState(prevRoomId);
  }
}

wss.on("connection", (ws) => {
  ws.roomId = null;
  ws.side = null;

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (!msg || typeof msg !== "object") return;

    if (msg.type === "join") {
      const roomId = String(msg.roomId || "ROOM1").trim() || "ROOM1";
      leaveCurrentRoom(ws);

      const room = getRoom(roomId);
      const assignedSide = chooseSideForClient(room, msg.side, ws);

      ws.roomId = roomId;
      ws.side = assignedSide;
      room.clients.add(ws);

      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({
          type: "joined",
          roomId,
          side: assignedSide
        }));
      }

      broadcastRoomState(roomId);
      return;
    }

    if (!ws.roomId || !rooms.has(ws.roomId)) return;
    const room = rooms.get(ws.roomId);

    if (msg.type === "sync_state" && msg.state && typeof msg.state === "object") {
      room.gameState = msg.state;
      broadcastRoomState(ws.roomId);
      return;
    }

    if (msg.type === "reset") {
      room.gameState = null;
      broadcastRoomState(ws.roomId);
    }
  });

  ws.on("close", () => {
    leaveCurrentRoom(ws);
  });

  ws.on("error", () => {
    leaveCurrentRoom(ws);
  });
});

server.listen(PORT, () => {
  console.log(`Сервер запущен на http://localhost:${PORT}`);
});