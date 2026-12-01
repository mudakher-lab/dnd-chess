const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const PUBLIC_DIR = __dirname;

const MIME_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".svg": "image/svg+xml",
  ".json": "application/json; charset=utf-8"
};

const server = http.createServer((req, res) => {
  const reqUrl = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  let pathname = decodeURIComponent(reqUrl.pathname);
  if (pathname === "/") pathname = "/index.html";

  const safePath = path.normalize(pathname).replace(/^(\.\.[/\\])+/, "");
  const filePath = path.join(PUBLIC_DIR, safePath);

  if (!filePath.startsWith(PUBLIC_DIR)) {
    res.writeHead(403);
    res.end("Forbidden");
    return;
  }

  fs.stat(filePath, (err, stat) => {
    if (err || !stat.isFile()) {
      res.writeHead(404);
      res.end("Not found");
      return;
    }

    const ext = path.extname(filePath).toLowerCase();
    res.writeHead(200, { "Content-Type": MIME_TYPES[ext] || "application/octet-stream" });
    fs.createReadStream(filePath).pipe(res);
  });
});

const wss = new WebSocketServer({ server });

// rooms: Map<roomName, { name, pin, state, clients: Set<WebSocket> }>
const rooms = new Map();

function getRoomsSummary() {
  const list = [];
  for (const [name, room] of rooms.entries()) {
    if (room.clients.size > 0) {
      list.push({
        name,
        locked: Boolean(room.pin),
        players: room.clients.size
      });
    }
  }
  return list;
}

function broadcastRoomsList() {
  const payload = JSON.stringify({
    type: "rooms_list",
    rooms: getRoomsSummary()
  });
  for (const client of wss.clients) {
    if (client.readyState === client.OPEN) {
      client.send(payload);
    }
  }
}

function broadcastRoomPlayers(room) {
  const payload = JSON.stringify({
    type: "room_players",
    count: room.clients.size
  });
  for (const client of room.clients) {
    if (client.readyState === client.OPEN) {
      client.send(payload);
    }
  }
}

function assignSideForRoom(room, preferredSide, isNewRoom) {
  const takenSides = new Set();
  for (const c of room.clients) {
    if (c.side === "bot" || c.side === "top") {
      takenSides.add(c.side);
    }
  }

  if (isNewRoom) {
    const cleanPref = preferredSide === "top" ? "top" : "bot";
    return cleanPref;
  }

  if (preferredSide === "bot" || preferredSide === "top") {
    if (!takenSides.has(preferredSide)) {
      return preferredSide;
    }
    const opposite = preferredSide === "bot" ? "top" : "bot";
    if (!takenSides.has(opposite)) {
      return opposite;
    }
    return "spectator";
  }

  if (!takenSides.has("bot")) return "bot";
  if (!takenSides.has("top")) return "top";
  return "spectator";
}

function cleanupClientRoom(ws) {
  if (!ws.roomName) return;
  const room = rooms.get(ws.roomName);
  const oldRoomName = ws.roomName;
  ws.roomName = null;
  ws.side = null;

  if (!room) return;
  room.clients.delete(ws);

  if (room.clients.size === 0) {
    rooms.delete(oldRoomName);
  } else {
    broadcastRoomPlayers(room);
  }
  broadcastRoomsList();
}

wss.on("connection", (ws) => {
  ws.roomName = null;
  ws.side = null;

  ws.send(JSON.stringify({
    type: "rooms_list",
    rooms: getRoomsSummary()
  }));

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(String(raw));
    } catch {
      return;
    }

    if (msg.type === "join_room") {
      const roomName = String(msg.room || "").trim();
      const pin = String(msg.pin || "").trim();
      const preferredSide = msg.preferredSide === "top" ? "top" : "bot";

      if (!roomName) {
        ws.send(JSON.stringify({
          type: "join_error",
          message: "Введите название комнаты."
        }));
        return;
      }

      let room = rooms.get(roomName);
      const isNewRoom = !room || room.clients.size === 0;

      if (!isNewRoom && room.pin && room.pin !== pin) {
        ws.send(JSON.stringify({
          type: "join_error",
          message: `Неверный код для комнаты «${roomName}».`
        }));
        return;
      }

      cleanupClientRoom(ws);

      if (!room || room.clients.size === 0) {
        room = {
          name: roomName,
          pin: pin || "",
          state: null,
          clients: new Set()
        };
        rooms.set(roomName, room);
      }

      const assignedSide = assignSideForRoom(room, preferredSide, isNewRoom);
      ws.roomName = roomName;
      ws.side = assignedSide;
      room.clients.add(ws);

      ws.send(JSON.stringify({
        type: "join_ok",
        room: roomName,
        locked: Boolean(room.pin),
        players: room.clients.size,
        assignedSide,
        state: room.state
      }));

      broadcastRoomPlayers(room);
      broadcastRoomsList();
      return;
    }

    if (msg.type === "sync_state" || msg.type === "reset_game" || msg.type === "new_game") {
      if (!ws.roomName) return;
      if (ws.side === "spectator") return;

      const room = rooms.get(ws.roomName);
      if (!room) return;

      if (msg.state && typeof msg.state === "object") {
        room.state = msg.state;
      }

      const forwardMsg = JSON.stringify({
        type: msg.type,
        state: room.state
      });

      for (const client of room.clients) {
        if (client !== ws && client.readyState === client.OPEN) {
          client.send(forwardMsg);
        }
      }
    }
  });

  ws.on("close", () => {
    cleanupClientRoom(ws);
  });
});

server.listen(PORT, () => {
  console.log(`Server listening on port ${PORT}`);
});
