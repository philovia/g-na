
const path = require("path");
const fs = require("fs");
const http = require("http");
const express = require("express");
const WebSocket = require("ws");

const PORT = Number(process.env.PORT) || 8080;
const MAX_ROOMS = 200;
const MAX_PLAYERS_PER_ROOM = 8;
const MAX_MESSAGE_BYTES = 4096;

const app = express();
const publicDir = path.join(__dirname, "public");
const publicIndex = path.join(publicDir, "index.html");
const rootIndex = path.join(__dirname, "index.html");

function resolveClientHtmlPath() {
  if (fs.existsSync(publicIndex)) return publicIndex;
  return rootIndex;
}

app.get("/health", (req, res) => {
  let totalPlayers = 0;
  for (const room of rooms.values()) {
    totalPlayers += room.size;
  }
  res.status(200).json({
    ok: true,
    rooms: rooms.size,
    players: totalPlayers,
  });
});

if (fs.existsSync(publicDir)) {
  app.use(express.static(publicDir));
}
app.use(express.static(__dirname));

app.get("*", (req, res) => {
  res.sendFile(resolveClientHtmlPath());
});

const server = http.createServer(app);
const wss = new WebSocket.Server({
  server,
  maxPayload: MAX_MESSAGE_BYTES,
});

// roomCode -> Map<clientId, { ws, name }>
const rooms = new Map();
let nextId = 1;

function sanitizeRoom(code) {
  return String(code || "")
    .trim()
    .toUpperCase()
    .replace(/[^A-Z0-9_-]/g, "")
    .slice(0, 16);
}

function sanitizeName(name) {
  const clean = String(name || "")
    .trim()
    .replace(/[^\w\s-]/g, "")
    .slice(0, 18);
  return clean || "Driver";
}

function sanitizeProfile(profile) {
  return profile === "SIM_SPORT" ? "SIM_SPORT" : "HYPER_ARCADE";
}

function broadcastToRoom(roomCode, payloadObj, excludeId = null) {
  const room = rooms.get(roomCode);
  if (!room) return;
  const raw = JSON.stringify(payloadObj);
  for (const [peerId, entry] of room.entries()) {
    if (peerId !== excludeId && entry.ws.readyState === WebSocket.OPEN) {
      entry.ws.send(raw);
    }
  }
}

function leaveCurrentRoom(ws) {
  const roomCode = ws.roomCode;
  const clientId = ws.clientId;
  if (!roomCode || !rooms.has(roomCode)) return;

  const room = rooms.get(roomCode);
  room.delete(clientId);

  if (room.size === 0) {
    rooms.delete(roomCode);
  } else {
    broadcastToRoom(roomCode, {
      type: "peer_left",
      id: clientId,
      playerCount: room.size,
    });
    broadcastToRoom(roomCode, {
      type: "ROOM_INFO",
      room: roomCode,
      count: room.size,
    });
  }

  ws.roomCode = null;
}

wss.on("connection", (ws) => {
  ws.clientId = `p_${nextId++}_${Math.random().toString(36).slice(2, 6)}`;
  ws.roomCode = null;
  ws.playerName = "Driver";

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (!msg || typeof msg.type !== "string") return;

    if (msg.type === "join" || msg.type === "JOIN") {
      const code = sanitizeRoom(msg.room);
      if (!code) {
        ws.send(
          JSON.stringify({ type: "error", message: "Invalid room code." })
        );
        return;
      }

      if (!rooms.has(code) && rooms.size >= MAX_ROOMS) {
        ws.send(
          JSON.stringify({
            type: "error",
            message: "Server room limit reached.",
          })
        );
        return;
      }

      leaveCurrentRoom(ws);

      if (!rooms.has(code)) {
        rooms.set(code, new Map());
      }
      const room = rooms.get(code);

      if (room.size >= MAX_PLAYERS_PER_ROOM) {
        ws.send(JSON.stringify({ type: "error", message: "Room is full." }));
        return;
      }

      const requestedName =
        (msg.player && msg.player.name) || msg.name || msg.id || "Driver";
      ws.playerName = sanitizeName(requestedName);
      ws.roomCode = code;
      room.set(ws.clientId, { ws, name: ws.playerName });

      const peers = [];
      for (const [peerId, entry] of room.entries()) {
        if (peerId !== ws.clientId) {
          peers.push({ id: peerId, name: entry.name });
        }
      }

      ws.send(
        JSON.stringify({
          type: "joined",
          id: ws.clientId,
          room: code,
          playerCount: room.size,
          peers,
        })
      );

      broadcastToRoom(
        code,
        {
          type: "peer_joined",
          id: ws.clientId,
          name: ws.playerName,
          playerCount: room.size,
        },
        ws.clientId
      );

      broadcastToRoom(code, {
        type: "ROOM_INFO",
        room: code,
        count: room.size,
      });
      return;
    }

    if (
      (msg.type === "state" || msg.type === "STATE") &&
      ws.roomCode &&
      rooms.has(ws.roomCode)
    ) {
      const pData =
        msg.player && typeof msg.player === "object" ? msg.player : msg;
      const tauntText =
        typeof pData.taunt === "string" ? pData.taunt.trim().slice(0, 64) : "";
      const gearNum = Math.min(5, Math.max(1, Number(pData.gear) || 1));

      broadcastToRoom(
        ws.roomCode,
        {
          type: "STATE",
          room: ws.roomCode,
          player: {
            id: ws.clientId,
            name: ws.playerName,
            x: Number(pData.x) || 0,
            y: Number(pData.y) || 0,
            angle: Number(pData.angle) || 0,
            vx: Number(pData.vx) || 0,
            vy: Number(pData.vy) || 0,
            speed: Number(pData.speed) || 0,
            gear: gearNum,
            profile: sanitizeProfile(pData.profile),
            boosting: Boolean(pData.boosting),
            score: Number(pData.score) || 0,
            heat: Number(pData.heat) || 0,
            color:
              typeof pData.color === "string"
                ? pData.color.slice(0, 12)
                : "#38bdf8",
            taunt: tauntText,
          },
        },
        ws.clientId
      );
    }
  });

  ws.on("close", () => {
    leaveCurrentRoom(ws);
  });

  ws.on("error", () => {
    leaveCurrentRoom(ws);
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`F1 Grand Prix Heat 3D server listening on 0.0.0.0:${PORT}`);
});

