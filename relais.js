const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const wss = new WebSocketServer({ port: PORT, maxPayload: 4096 });

const rooms = new Map();
const roomBuffers = new Map();

function joinRoom(ws, roomKey) {
  if (ws.roomKey === roomKey) return;
  if (ws.roomKey && rooms.has(ws.roomKey)) {
    rooms.get(ws.roomKey).delete(ws);
    if (rooms.get(ws.roomKey).size === 0) {
      rooms.delete(ws.roomKey);
      roomBuffers.delete(ws.roomKey);
    }
  }
  ws.roomKey = roomKey;
  if (!rooms.has(roomKey)) rooms.set(roomKey, new Set());
  rooms.get(roomKey).add(ws);
}

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.msgCount = 0;
  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (raw) => {
    if (++ws.msgCount > 25) return;
    let pkt;
    try { pkt = JSON.parse(raw.toString()); } catch { return; }
    if (!pkt || !pkt.srv || !pkt.z) return;

    const roomKey = `${pkt.srv}:${pkt.z}`;
    joinRoom(ws, roomKey);

    if (pkt.type === "AETH_ZONE_CHAT") {
      const peers = rooms.get(roomKey);
      if (!peers) return;
      const out = JSON.stringify(pkt);
      peers.forEach((client) => {
        if (client !== ws && client.readyState === 1) client.send(out);
      });
    } else if (pkt.type === "AETH_PEER_ENC") {
      if (!roomBuffers.has(roomKey)) roomBuffers.set(roomKey, []);
      roomBuffers.get(roomKey).push(pkt);
    }
  });

  ws.on("close", () => {
    if (ws.roomKey && rooms.has(ws.roomKey)) {
      rooms.get(ws.roomKey).delete(ws);
      if (rooms.get(ws.roomKey).size === 0) {
        rooms.delete(ws.roomKey);
        roomBuffers.delete(ws.roomKey);
      }
    }
  });
});

setInterval(() => {
  for (const [roomKey, batch] of roomBuffers.entries()) {
    if (!batch.length) continue;
    const peers = rooms.get(roomKey);
    if (peers && peers.size > 1) {
      const payload = JSON.stringify({ type: "AETH_BATCH", items: batch });
      peers.forEach((client) => {
        if (client.readyState === 1) client.send(payload);
      });
    }
    roomBuffers.set(roomKey, []);
  }
}, 100);

setInterval(() => {
  wss.clients.forEach((ws) => {
    ws.msgCount = 0;
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 10000);

console.log(`Relais WebSocket Aethelgard actif sur le port ${PORT}`);
