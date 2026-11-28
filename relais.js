const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("Aethelgard Online WebSocket Relay OK");
});

const wss = new WebSocketServer({ server });

// Associe chaque socket a son serveur ("Aethelgard", "Velorisk", "Sylavania") et son identifiant joueur
const clients = new Map();

function broadcastToServer(srvName, payloadStr, senderWs = null) {
  if (!srvName) return;
  for (const [ws, meta] of clients.entries()) {
    if (ws === senderWs) continue;
    if (ws.readyState !== ws.OPEN) continue;
    if (meta.srv !== srvName) continue;
    ws.send(payloadStr);
  }
}

wss.on("connection", (ws) => {
  clients.set(ws, { srv: null, id: null });
  ws.isAlive = true;

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }
    if (!msg || typeof msg !== "object") return;

    const meta = clients.get(ws) || { srv: null, id: null };
    const srvName = typeof msg.srv === "string" && msg.srv.trim() ? msg.srv.trim() : meta.srv;
    const playerId = typeof msg.id === "string" ? msg.id : (typeof msg.fromId === "string" ? msg.fromId : meta.id);

    if (srvName) meta.srv = srvName;
    if (playerId) meta.id = playerId;
    clients.set(ws, meta);

    if (msg.type === "AETH_PEER_LEAVE" && meta.srv && meta.id) {
      const leavePayload = JSON.stringify({
        type: "AETH_PEER_LEAVE",
        id: meta.id,
        srv: meta.srv,
        ts: Date.now()
      });
      broadcastToServer(meta.srv, leavePayload, ws);
      return;
    }

    if (meta.srv) {
      broadcastToServer(meta.srv, JSON.stringify(msg), ws);
    }
  });

  ws.on("close", () => {
    const meta = clients.get(ws);
    clients.delete(ws);
    if (meta && meta.srv && meta.id) {
      broadcastToServer(
        meta.srv,
        JSON.stringify({
          type: "AETH_PEER_LEAVE",
          id: meta.id,
          srv: meta.srv,
          ts: Date.now()
        }),
        ws
      );
    }
  });

  ws.on("error", () => {
    clients.delete(ws);
  });
});

// Garde les connexions actives propres sur les hebergeurs gratuits
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      const meta = clients.get(ws);
      clients.delete(ws);
      ws.terminate();
      if (meta && meta.srv && meta.id) {
        broadcastToServer(
          meta.srv,
          JSON.stringify({ type: "AETH_PEER_LEAVE", id: meta.id, srv: meta.srv, ts: Date.now() })
        );
      }
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

wss.on("close", () => clearInterval(heartbeat));

server.listen(PORT, () => {
  console.log("Relais Aethelgard demarre sur le port " + PORT);
});