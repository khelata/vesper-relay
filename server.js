import http from "node:http";
import { Readable } from "node:stream";
import express from "express";
import { google } from "googleapis";
import { WebSocketServer } from "ws";

const app = express();
app.use(express.json({ limit: "256kb" }));

const FRIEND_CODE_RE = /^VSP-[2-9A-HJ-NP-Z]{4}-[2-9A-HJ-NP-Z]{4}-[2-9A-HJ-NP-Z]{4}$/;
const MAX_INBOX_SIZE = 200;
const BACKUP_FILENAME = "vesper-relay-backup.json";

const directory = new Map(); // friendCode -> profile
const inboxes = new Map();   // friendCode -> Map<packetId, MeshEnvelope>
const sockets = new Map();   // friendCode -> Set<WebSocket>

let backupFileId = null;
let backupTimer = null;
let isBackingUp = false;

function isValidCode(code) {
  return typeof code === "string" && FRIEND_CODE_RE.test(code);
}

function getDriveClient() {
  const { GOOGLE_CLIENT_ID, GOOGLE_CLIENT_SECRET, GOOGLE_REFRESH_TOKEN } = process.env;
  if (!GOOGLE_CLIENT_ID || !GOOGLE_CLIENT_SECRET || !GOOGLE_REFRESH_TOKEN) {
    return null;
  }
  const auth = new google.auth.OAuth2(GOOGLE_CLIENT_ID, GOOGLE_CLIENT_SECRET);
  auth.setCredentials({ refresh_token: GOOGLE_REFRESH_TOKEN });
  return google.drive({ version: "v3", auth });
}

function serializeState() {
  const serializedInboxes = {};
  for (const [code, box] of inboxes.entries()) {
    serializedInboxes[code] = Array.from(box.values());
  }
  return JSON.stringify({
    savedAt: Date.now(),
    directory: Object.fromEntries(directory.entries()),
    inboxes: serializedInboxes
  });
}

async function restoreFromDrive() {
  const drive = getDriveClient();
  if (!drive) {
    console.log("Google Drive env vars not set; running in-memory only.");
    return;
  }
  try {
    const folderId = process.env.GDRIVE_FOLDER_ID;
    const query = folderId
      ? `name='${BACKUP_FILENAME}' and '${folderId}' in parents and trashed=false`
      : `name='${BACKUP_FILENAME}' and trashed=false`;

    const listRes = await drive.files.list({
      q: query,
      fields: "files(id, name, modifiedTime)",
      orderBy: "modifiedTime desc",
      pageSize: 1
    });

    const file = listRes.data.files?.[0];
    if (!file) {
      console.log("No existing Drive backup found; starting fresh.");
      return;
    }

    backupFileId = file.id;
    const fileRes = await drive.files.get(
      { fileId: backupFileId, alt: "media" },
      { responseType: "json" }
    );
    const data = fileRes.data;
    if (data?.directory) {
      for (const [code, profile] of Object.entries(data.directory)) {
        directory.set(code, profile);
      }
    }
    if (data?.inboxes) {
      for (const [code, packets] of Object.entries(data.inboxes)) {
        const box = new Map();
        for (const pkt of packets) {
          if (pkt?.packetId) box.set(pkt.packetId, pkt);
        }
        inboxes.set(code, box);
      }
    }
    console.log(`Restored ${directory.size} directory entries from Google Drive.`);
  } catch (err) {
    console.error("Drive restore failed:", err.message);
  }
}

async function saveBackupToDrive() {
  const drive = getDriveClient();
  if (!drive || isBackingUp) return;
  isBackingUp = true;
  try {
    const bodyStream = Readable.from([serializeState()]);
    const media = { mimeType: "application/json", body: bodyStream };

    if (backupFileId) {
      await drive.files.update({ fileId: backupFileId, media });
    } else {
      const folderId = process.env.GDRIVE_FOLDER_ID;
      const requestBody = folderId
        ? { name: BACKUP_FILENAME, parents: [folderId] }
        : { name: BACKUP_FILENAME };

      const created = await drive.files.create({
        requestBody,
        media,
        fields: "id"
      });
      backupFileId = created.data.id || null;
    }
  } catch (err) {
    console.error("Drive backup failed:", err.message);
  } finally {
    isBackingUp = false;
  }
}

function scheduleBackup() {
  if (backupTimer) clearTimeout(backupTimer);
  backupTimer = setTimeout(() => {
    saveBackupToDrive();
  }, 10_000);
}

app.get("/health", (_req, res) => {
  res.status(200).json({ ok: true, service: "vesper-relay", driveBackup: Boolean(getDriveClient()) });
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
  scheduleBackup();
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

  const active = sockets.get(targetFriendCode);
  if (active && active.size > 0) {
    const payload = JSON.stringify(envelope);
    for (const ws of active) {
      if (ws.readyState === 1) ws.send(payload);
    }
  }

  if (!inboxes.has(targetFriendCode)) {
    inboxes.set(targetFriendCode, new Map());
  }
  const box = inboxes.get(targetFriendCode);
  if (box.size >= MAX_INBOX_SIZE) {
    const oldestKey = box.keys().next().value;
    if (oldestKey) box.delete(oldestKey);
  }
  box.set(envelope.packetId, envelope);
  scheduleBackup();

  res.status(202).json({ queued: true, packetId: envelope.packetId });
});

app.get("/v1/inbox/:friendCode", (req, res) => {
  const { friendCode } = req.params;
  if (!isValidCode(friendCode)) {
    return res.status(400).json({ error: "Invalid friendCode" });
  }
  const box = inboxes.get(friendCode);
  res.status(200).json({ packets: box ? Array.from(box.values()) : [] });
});

app.delete("/v1/inbox/:friendCode/:packetId", (req, res) => {
  const { friendCode, packetId } = req.params;
  if (!isValidCode(friendCode)) {
    return res.status(400).json({ error: "Invalid friendCode" });
  }
  const box = inboxes.get(friendCode);
  if (box && box.delete(packetId)) {
    scheduleBackup();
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

  if (!sockets.has(friendCode)) sockets.set(friendCode, new Set());
  sockets.get(friendCode).add(ws);

  const box = inboxes.get(friendCode);
  if (box) {
    for (const envelope of box.values()) {
      if (ws.readyState === 1) ws.send(JSON.stringify(envelope));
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

// Periodic 10-minute backup safety net
setInterval(() => {
  saveBackupToDrive();
}, 10 * 60 * 1000);

const PORT = process.env.PORT || 3000;
await restoreFromDrive();
server.listen(PORT, () => {
  console.log(`Vesper Render relay listening on port ${PORT}`);
});