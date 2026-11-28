const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("Aethelgard Online WebSocket Relay OK");
});

const wss = new WebSocketServer({ server, maxPayload: 16384 });

// clients: Map<WebSocket, { srv: string|null, id: string|null, roomKey: string|null, msgCount: number }>
const clients = new Map();
const rooms = new Map();       // "Serveur:Zone" -> Set<WebSocket>
const roomBuffers = new Map(); // "Serveur:Zone" -> Array<object>

function joinRoom(ws, meta, roomKey) {
  if (!roomKey || meta.roomKey === roomKey) return;
  if (meta.roomKey && rooms.has(meta.roomKey)) {
    rooms.get(meta.roomKey).delete(ws);
    if (rooms.get(meta.roomKey).size === 0) {
      rooms.delete(meta.roomKey);
      roomBuffers.delete(meta.roomKey);
    }
  }
  meta.roomKey = roomKey;
  if (!rooms.has(roomKey)) rooms.set(roomKey, new Set());
  rooms.get(roomKey).add(ws);
}

function removeFromRoom(ws, meta) {
  if (meta && meta.roomKey && rooms.has(meta.roomKey)) {
    rooms.get(meta.roomKey).delete(ws);
    if (rooms.get(meta.roomKey).size === 0) {
      rooms.delete(meta.roomKey);
      roomBuffers.delete(meta.roomKey);
    }
    meta.roomKey = null;
  }
}

function broadcastToServer(srvName, payloadStr, senderWs = null) {
  if (!srvName) return;
  for (const [ws, meta] of clients.entries()) {
    if (ws === senderWs) continue;
    if (ws.readyState !== ws.OPEN) continue;
    if (meta.srv !== srvName) continue;
    ws.send(payloadStr);
  }
}

function sendPeerLeave(ws, meta) {
  if (!meta || !meta.srv || !meta.id) return;
  const leavePayload = JSON.stringify({
    type: "AETH_PEER_LEAVE",
    id: meta.id,
    srv: meta.srv,
    ts: Date.now()
  });
  broadcastToServer(meta.srv, leavePayload, ws);
}

wss.on("connection", (ws) => {
  const meta = { srv: null, id: null, roomKey: null, msgCount: 0 };
  clients.set(ws, meta);
  ws.isAlive = true;

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (raw) => {
    meta.msgCount++;
    if (meta.msgCount > 60) return;

    let pkt;
    try {
      pkt = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }
    if (!pkt || typeof pkt !== "object") return;

    const srvName = typeof pkt.srv === "string" && pkt.srv.trim() ? pkt.srv.trim() : meta.srv;
    const playerId =
      typeof pkt.id === "string" && pkt.id
        ? pkt.id
        : (typeof pkt.fromId === "string" && pkt.fromId ? pkt.fromId : meta.id);

    if (srvName) meta.srv = srvName;
    if (playerId) meta.id = playerId;

    if (!meta.srv) return;

    if (pkt.type === "AETH_PEER_LEAVE") {
      removeFromRoom(ws, meta);
      sendPeerLeave(ws, meta);
      return;
    }

    if (typeof pkt.z === "string" && pkt.z) {
      joinRoom(ws, meta, `${meta.srv}:${pkt.z}`);
    }

    if (pkt.type === "AETH_PEER_ENC" && meta.roomKey) {
      if (!roomBuffers.has(meta.roomKey)) roomBuffers.set(meta.roomKey, []);
      roomBuffers.get(meta.roomKey).push(pkt);
      // Diffuse aussi au niveau du serveur pour la liste des connectes et les changements de zone
      broadcastToServer(meta.srv, JSON.stringify(pkt), ws);
      return;
    }

    broadcastToServer(meta.srv, JSON.stringify(pkt), ws);
  });

  ws.on("close", () => {
    const currentMeta = clients.get(ws) || meta;
    removeFromRoom(ws, currentMeta);
    clients.delete(ws);
    sendPeerLeave(ws, currentMeta);
  });

  ws.on("error", () => {
    const currentMeta = clients.get(ws) || meta;
    removeFromRoom(ws, currentMeta);
    clients.delete(ws);
  });
});

// Envoi groupe des positions par zone toutes les 100 ms
const batchTimer = setInterval(() => {
  for (const [roomKey, batch] of roomBuffers.entries()) {
    if (!batch.length) continue;
    const peers = rooms.get(roomKey);
    if (peers && peers.size > 1) {
      const payload = JSON.stringify({ type: "AETH_BATCH", items: batch });
      for (const client of peers) {
        if (client.readyState === client.OPEN) client.send(payload);
      }
    }
    roomBuffers.set(roomKey, []);
  }
}, 100);

// Reset anti-spam + heartbeat toutes les 10 secondes
const heartbeat = setInterval(() => {
  for (const [ws, meta] of clients.entries()) {
    meta.msgCount = 0;
    if (ws.isAlive === false) {
      removeFromRoom(ws, meta);
      clients.delete(ws);
      ws.terminate();
      sendPeerLeave(ws, meta);
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 10000);

wss.on("close", () => {
  clearInterval(batchTimer);
  clearInterval(heartbeat);
});

server.listen(PORT, () => {
  console.log("Relais WebSocket Aethelgard actif sur le port " + PORT);
});