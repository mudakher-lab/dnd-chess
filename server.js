const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const PUBLIC_DIR = __dirname;
const STORAGE_FILE = path.join(__dirname, "rooms-data.json");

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

// Хранилище комнат в памяти сервера:
// name -> { name, pin, state, sides: { bot: clientId|null, top: clientId|null }, clients: Set<ws>, lastActive }
const rooms = new Map();
let nextClientId = 1;
let saveTimer = null;

const ROOM_TTL_MS = 24 * 60 * 60 * 1000; // 24 часа неактивности

function serializeRooms() {
  const arr = [];
  for (const room of rooms.values()) {
    arr.push({
      name: room.name,
      pin: room.pin || "",
      state: room.state || null,
      sides: {
        bot: room.sides?.bot || null,
        top: room.sides?.top || null
      },
      lastActive: room.lastActive || Date.now()
    });
  }
  return arr;
}

function writeRoomsToDiskSync() {
  try {
    const payload = JSON.stringify({ savedAt: Date.now(), rooms: serializeRooms() }, null, 2);
    const tmpFile = `${STORAGE_FILE}.tmp`;
    fs.writeFileSync(tmpFile, payload, "utf8");
    fs.renameSync(tmpFile, STORAGE_FILE);
  } catch (err) {
    console.error("Failed to save rooms to disk:", err.message);
  }
}

function scheduleSaveRooms() {
  if (saveTimer) clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    saveTimer = null;
    writeRoomsToDiskSync();
  }, 250);
}

function loadRoomsFromDisk() {
  try {
    if (!fs.existsSync(STORAGE_FILE)) return;
    const raw = fs.readFileSync(STORAGE_FILE, "utf8");
    const parsed = JSON.parse(raw);
    const list = Array.isArray(parsed?.rooms) ? parsed.rooms : [];
    const now = Date.now();

    for (const item of list) {
      if (!item || typeof item.name !== "string" || !item.name.trim()) continue;
      const lastActive = Number(item.lastActive) || now;
      if (now - lastActive > ROOM_TTL_MS) continue;

      const cleanName = item.name.trim();
      rooms.set(cleanName, {
        name: cleanName,
        pin: typeof item.pin === "string" ? item.pin : "",
        state: item.state && typeof item.state === "object" ? item.state : null,
        sides: {
          bot: typeof item.sides?.bot === "string" ? item.sides.bot : null,
          top: typeof item.sides?.top === "string" ? item.sides.top : null
        },
        clients: new Set(),
        lastActive
      });
    }
    console.log(`Loaded ${rooms.size} room(s) from ${path.basename(STORAGE_FILE)}`);
  } catch (err) {
    console.error("Failed to load rooms from disk:", err.message);
  }
}

function getRoomsSummary() {
  const list = [];
  for (const room of rooms.values()) {
    list.push({
      name: room.name,
      locked: Boolean(room.pin),
      players: room.clients.size
    });
  }
  return list;
}

function broadcastRoomsList(wss) {
  const payload = JSON.stringify({
    type: "rooms_list",
    rooms: getRoomsSummary()
  });
  for (const client of wss.clients) {
    if (client.readyState === 1) {
      client.send(payload);
    }
  }
}

function broadcastRoomPlayers(room) {
  const payload = JSON.stringify({
    type: "room_players",
    count: room.clients.size
  });
  for (const ws of room.clients) {
    if (ws.readyState === 1) {
      ws.send(payload);
    }
  }
}

function broadcastToOthers(room, senderWs, messageObj) {
  const payload = JSON.stringify(messageObj);
  for (const ws of room.clients) {
    if (ws !== senderWs && ws.readyState === 1) {
      ws.send(payload);
    }
  }
}

function assignSideForRoom(room, clientId, preferredSide) {
  // Если этот клиент уже занимал сторону в этой комнате — возвращаем её
  if (room.sides.bot === clientId) return "bot";
  if (room.sides.top === clientId) return "top";

  // Освобождаем слот, если привязанный к нему сокет сейчас не в сети
  const activeIds = new Set(
    Array.from(room.clients)
      .map(c => c._clientId)
      .filter(Boolean)
  );
  if (room.sides.bot && !activeIds.has(room.sides.bot)) {
    room.sides.bot = null;
  }
  if (room.sides.top && !activeIds.has(room.sides.top)) {
    room.sides.top = null;
  }

  const want = preferredSide === "top" ? "top" : "bot";
  const other = want === "top" ? "bot" : "top";

  if (!room.sides[want]) {
    room.sides[want] = clientId;
    return want;
  }
  if (!room.sides[other]) {
    room.sides[other] = clientId;
    return other;
  }
  return "spectator";
}

function detachClientFromRoom(ws, wss) {
  const roomName = ws._roomName;
  if (!roomName) return;
  const room = rooms.get(roomName);
  ws._roomName = null;
  if (!room) return;

  room.clients.delete(ws);
  room.lastActive = Date.now();
  scheduleSaveRooms();
  broadcastRoomPlayers(room);
  broadcastRoomsList(wss);
}

loadRoomsFromDisk();

// Периодическая очистка совсем старых заброшенных комнат
setInterval(() => {
  const now = Date.now();
  let changed = false;
  for (const [name, room] of rooms.entries()) {
    if (room.clients.size === 0 && now - room.lastActive > ROOM_TTL_MS) {
      rooms.delete(name);
      changed = true;
    }
  }
  if (changed) {
    scheduleSaveRooms();
    if (wssRef) {
      broadcastRoomsList(wssRef);
    }
  }
}, 15 * 60 * 1000);

const server = http.createServer((req, res) => {
  const reqUrl = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  let filePath = path.join(PUBLIC_DIR, reqUrl.pathname === "/" ? "index.html" : reqUrl.pathname);

  // Защита от выхода за пределы директории проекта
  if (!filePath.startsWith(PUBLIC_DIR)) {
    res.writeHead(403);
    res.end("Forbidden");
    return;
  }

  fs.stat(filePath, (err, stats) => {
    if (err || !stats.isFile()) {
      res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("Not found");
      return;
    }
    const ext = path.extname(filePath).toLowerCase();
    res.writeHead(200, { "Content-Type": MIME_TYPES[ext] || "application/octet-stream" });
    fs.createReadStream(filePath).pipe(res);
  });
});

const wss = new WebSocketServer({ server });
const wssRef = wss;

wss.on("connection", (ws) => {
  ws._clientId = String(nextClientId++);
  ws._roomName = null;

  ws.send(JSON.stringify({
    type: "rooms_list",
    rooms: getRoomsSummary()
  }));

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.type === "join_room") {
      const roomName = String(msg.room || "").trim();
      const pin = String(msg.pin || "").trim();
      const preferredSide = msg.preferredSide === "top" ? "top" : "bot";
      if (msg.clientId && typeof msg.clientId === "string") {
        ws._clientId = msg.clientId.slice(0, 64);
      }

      if (!roomName) {
        ws.send(JSON.stringify({ type: "join_error", message: "Введите название комнаты." }));
        return;
      }

      let room = rooms.get(roomName);
      if (!room) {
        room = {
          name: roomName,
          pin: pin,
          state: null,
          sides: { bot: null, top: null },
          clients: new Set(),
          lastActive: Date.now()
        };
        rooms.set(roomName, room);
      } else if (room.pin && room.pin !== pin) {
        ws.send(JSON.stringify({ type: "join_error", message: "Неверный код доступа к комнате." }));
        return;
      }

      detachClientFromRoom(ws, wss);

      const assignedSide = assignSideForRoom(room, ws._clientId, preferredSide);
      room.clients.add(ws);
      room.lastActive = Date.now();
      ws._roomName = roomName;
      scheduleSaveRooms();

      ws.send(JSON.stringify({
        type: "join_ok",
        room: room.name,
        locked: Boolean(room.pin),
        players: room.clients.size,
        assignedSide,
        clientId: ws._clientId,
        state: room.state
      }));

      broadcastRoomPlayers(room);
      broadcastRoomsList(wss);
      return;
    }

    if (!ws._roomName) return;
    const room = rooms.get(ws._roomName);
    if (!room) return;
    room.lastActive = Date.now();

    if (msg.type === "sync_state") {
      if (msg.state && typeof msg.state === "object") {
        room.state = msg.state;
        scheduleSaveRooms();
        broadcastToOthers(room, ws, {
          type: "sync_state",
          state: room.state
        });
      }
      return;
    }

    if (msg.type === "reset_game" || msg.type === "new_game") {
      if (msg.state && typeof msg.state === "object") {
        room.state = msg.state;
      } else {
        room.state = null;
      }
      scheduleSaveRooms();
      broadcastToOthers(room, ws, {
        type: "reset_game",
        state: room.state
      });
    }
  });

  ws.on("close", () => {
    detachClientFromRoom(ws, wss);
  });

  ws.on("error", () => {
    detachClientFromRoom(ws, wss);
  });
});

for (const sig of ["SIGINT", "SIGTERM"]) {
  process.on(sig, () => {
    if (saveTimer) {
      clearTimeout(saveTimer);
      saveTimer = null;
    }
    writeRoomsToDiskSync();
    process.exit(0);
  });
}

server.listen(PORT, () => {
  console.log(`Server listening on http://localhost:${PORT}`);
});
