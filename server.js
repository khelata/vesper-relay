import http from "node:http";
import express from "express";
import { WebSocketServer } from "ws";

const app = express();
app.use(express.json({ limit: "256kb" }));

const FRIEND_CODE_RE = /^VSP-[2-9A-HJ-NP-Z]{4}-[2-9A-HJ-NP-Z]{4}-[2-9A-HJ-NP-Z]{4}$/;
const MAX_INBOX_SIZE = 200;

// In-memory stores (swap for Redis/Postgres if you need persistence across Render restarts)
const directory = new Map(); // friendCode -> { friendCode, displayName, publicKeyBase64, updatedAt }
const inboxes = new Map();   // friendCode -> Map<packetId, MeshEnvelope>
const sockets = new Map();   // friendCode -> Set<WebSocket>

function isValidCode(code) {
  return typeof code === "string" && FRIEND_CODE_RE.test(code);
}

app.get("/health", (_req, res) => {
  res.status(200).json({ ok: true, service: "vesper-relay" });
});

app.put("/v1/directory/:friendCode", (req, res) => {
  const { friendCode } = req.params;
  const { displayName, publicKeyBase64 } = req.body || {};

  if (!isValidCode(friendCode) || typeof publicKeyBase64 !== "string" || !publicKeyBase64) {
    return res.status(400).json({ error: "Invalid friendCode or publicKeyBase64" });
  }

  const profile = {
    friendCode,
    displayName: typeof displayName === "string" && displayName.trim()
      ? displayName.trim().slice(0, 64)
      : `Peer ${friendCode.slice(-4)}`,
    publicKeyBase64: publicKeyBase64.slice(0, 512),
    updatedAt: Date.now()
  };

  directory.set(friendCode, profile);
  res.status(200).json(profile);
});

app.get("/v1/directory/:friendCode", (req, res) => {
  const { friendCode } = req.params;
  if (!isValidCode(friendCode)) {
    return res.status(400).json({ error: "Invalid friendCode" });
  }
  const profile = directory.get(friendCode);
  if (!profile) {
    return res.status(404).json({ error: "Not found" });
  }
  res.status(200).json(profile);
});

app.post("/v1/inbox/:targetFriendCode", (req, res) => {
  const { targetFriendCode } = req.params;
  const envelope = req.body;

  if (
    !isValidCode(targetFriendCode) ||
    !envelope ||
    typeof envelope.packetId !== "string" ||
    typeof envelope.packetKind !== "string" ||
    typeof envelope.senderFriendCode !== "string"
  ) {
    return res.status(400).json({ error: "Invalid encrypted envelope" });
  }

  // Deliver immediately to active WebSocket listeners if online
  const active = sockets.get(targetFriendCode);
  if (active && active.size > 0) {
    const payload = JSON.stringify(envelope);
    for (const ws of active) {
      if (ws.readyState === 1) {
        ws.send(payload);
      }
    }
  }

  // Also retain in inbox until client acknowledges via DELETE (for offline / REST poll fallback)
  if (!inboxes.has(targetFriendCode)) {
    inboxes.set(targetFriendCode, new Map());
  }
  const box = inboxes.get(targetFriendCode);
  if (box.size >= MAX_INBOX_SIZE) {
    const oldestKey = box.keys().next().value;
    if (oldestKey) box.delete(oldestKey);
  }
  box.set(envelope.packetId, envelope);

  res.status(202).json({ queued: true, packetId: envelope.packetId });
});

app.get("/v1/inbox/:friendCode", (req, res) => {
  const { friendCode } = req.params;
  if (!isValidCode(friendCode)) {
    return res.status(400).json({ error: "Invalid friendCode" });
  }
  const box = inboxes.get(friendCode);
  const packets = box ? Array.from(box.values()) : [];
  res.status(200).json({ packets });
});

app.delete("/v1/inbox/:friendCode/:packetId", (req, res) => {
  const { friendCode, packetId } = req.params;
  if (!isValidCode(friendCode)) {
    return res.status(400).json({ error: "Invalid friendCode" });
  }
  const box = inboxes.get(friendCode);
  if (box) {
    box.delete(packetId);
  }
  res.status(200).json({ deleted: true });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: "/v1/ws" });

wss.on("connection", (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const friendCode = url.searchParams.get("friendCode") || "";

  if (!isValidCode(friendCode)) {
    ws.close(1008, "Invalid friendCode");
    return;
  }

  if (!sockets.has(friendCode)) {
    sockets.set(friendCode, new Set());
  }
  sockets.get(friendCode).add(ws);

  // Flush any queued packets right away on connect
  const box = inboxes.get(friendCode);
  if (box) {
    for (const envelope of box.values()) {
      if (ws.readyState === 1) {
        ws.send(JSON.stringify(envelope));
      }
    }
  }

  ws.on("close", () => {
    const set = sockets.get(friendCode);
    if (set) {
      set.delete(ws);
      if (set.size === 0) sockets.delete(friendCode);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Vesper Render relay listening on port ${PORT}`);

  // Self-ping every 14 minutes using Render's automatic public URL
  const selfUrl = process.env.RENDER_EXTERNAL_URL || process.env.SELF_URL;
  if (selfUrl) {
    const healthUrl = `${selfUrl.replace(/\/$/, "")}/health`;
    setInterval(async () => {
      try {
        const res = await fetch(healthUrl);
        console.log(`Keep-alive ping (${healthUrl}): ${res.status}`);
      } catch (err) {
        console.error("Keep-alive ping failed:", err.message);
      }
    }, 14 * 60 * 1000);
  }
});