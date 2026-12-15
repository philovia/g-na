const path = require("path");
const http = require("http");
const express = require("express");
const WebSocket = require("ws");

const PORT = Number(process.env.PORT) || 8080;
const MAX_ROOMS = 200;
const MAX_PLAYERS_PER_ROOM = 8;
const MAX_MESSAGE_BYTES = 4096;

const app = express();
const publicDir = path.join(__dirname, "public");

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

app.use(express.static(publicDir));

app.get("*", (req, res) => {
  res.sendFile(path.join(publicDir, "index.html"));
});

const server = http.createServer(app);
const wss = new WebSocket.Server({
  server,
  maxPayload: MAX_MESSAGE_BYTES,
});

// roomCode -> Map<clientId, ws>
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

function leaveCurrentRoom(ws) {
  const roomCode = ws.roomCode;
  const clientId = ws.clientId;
  if (!roomCode || !rooms.has(roomCode)) return;

  const room = rooms.get(roomCode);
  room.delete(clientId);

  for (const [otherId, otherWs] of room.entries()) {
    if (otherWs.readyState === WebSocket.OPEN) {
      otherWs.send(
        JSON.stringify({
          type: "peer_left",
          id: clientId,
          playerCount: room.size,
        })
      );
    }
  }

  if (room.size === 0) {
    rooms.delete(roomCode);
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

    if (msg.type === "join") {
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

      ws.playerName = sanitizeName(msg.name);
      ws.roomCode = code;
      room.set(ws.clientId, ws);

      const peers = [];
      for (const [peerId, peerWs] of room.entries()) {
        if (peerId !== ws.clientId) {
          peers.push({ id: peerId, name: peerWs.playerName });
          if (peerWs.readyState === WebSocket.OPEN) {
            peerWs.send(
              JSON.stringify({
                type: "peer_joined",
                id: ws.clientId,
                name: ws.playerName,
                playerCount: room.size,
              })
            );
          }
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
      return;
    }

    if (msg.type === "state" && ws.roomCode && rooms.has(ws.roomCode)) {
      const room = rooms.get(ws.roomCode);
      const payload = JSON.stringify({
        type: "state",
        id: ws.clientId,
        name: ws.playerName,
        x: Number(msg.x) || 0,
        y: Number(msg.y) || 0,
        angle: Number(msg.angle) || 0,
        vx: Number(msg.vx) || 0,
        vy: Number(msg.vy) || 0,
        score: Number(msg.score) || 0,
        heat: Number(msg.heat) || 0,
        color:
          typeof msg.color === "string" ? msg.color.slice(0, 12) : "#38bdf8",
      });

      for (const [peerId, peerWs] of room.entries()) {
        if (peerId !== ws.clientId && peerWs.readyState === WebSocket.OPEN) {
          peerWs.send(payload);
        }
      }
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
  console.log(`Getaway Drift server listening on 0.0.0.0:${PORT}`);
});
