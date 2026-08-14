const express = require("express");
const http = require("http");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const QRCode = require("qrcode");
const { WebSocketServer } = require("ws");

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const PORT = Number(process.env.PORT || 3000);
const HOST = process.env.HOST || "0.0.0.0";
const TTL_MS = 60_000;

// In-memory demo store.
// Production: move sessions, account state and replay protection to a database/cache.
const sessions = new Map();
const desktopSockets = new Map();

// --- QR-1.3: Web's own independent device identity + channel ---
// Once linked, Web is authenticated to the backend on its own terms.
// It is never looked up "through" the phone, and nothing below ever
// checks whether the phone is currently online.
const devices = new Map();          // deviceToken -> { deviceId, accountId, linkedAt }
const deviceSockets = new Map();    // deviceToken -> ws (persistent, not 60s-limited)
const messagesByAccount = new Map(); // accountId -> [{ id, from, text, at }]

function getMessages(accountId) {
  if (!messagesByAccount.has(accountId)) messagesByAccount.set(accountId, []);
  return messagesByAccount.get(accountId);
}

function broadcastToAccountDevices(accountId, message) {
  for (const [token, device] of devices.entries()) {
    if (device.accountId !== accountId) continue;
    const ws = deviceSockets.get(token);
    if (ws && ws.readyState === 1) ws.send(JSON.stringify(message));
  }
}

function requireDevice(req, res, next) {
  const device = devices.get(req.params.deviceToken);
  if (!device) return res.status(401).json({ error: "Unknown device." });
  req.device = device;
  next();
}

app.use(express.json());

function randomToken(bytes = 32) {
  return crypto.randomBytes(bytes).toString("base64url");
}

function getLanHost(req) {
  // For a real deployment, set PUBLIC_BASE_URL to the HTTPS URL reachable by the phone.
  if (process.env.PUBLIC_BASE_URL) return process.env.PUBLIC_BASE_URL.replace(/\/$/, "");
  const host = req.headers.host || `localhost:${PORT}`;
  return `${req.protocol}://${host}`;
}

function closeSocket(ws) {
  try { ws.close(); } catch (_) {}
}

function broadcast(sessionId, message) {
  const ws = desktopSockets.get(sessionId);
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(message));
  }
}

function terminateSession(session, reason = "expired") {
  if (!session || session.status === "terminated") return;
  session.status = "terminated";
  session.terminatedAt = Date.now();
  session.terminateReason = reason;
  broadcast(session.id, { type: "QR_TERMINATED", reason });
  const ws = desktopSockets.get(session.id);
  if (ws) closeSocket(ws);
  desktopSockets.delete(session.id);
}

function createSession(accountId) {
  // Critical rule: only ONE live QR may exist for this account.
  // Generating a new QR immediately terminates the previous QR.
  for (const session of sessions.values()) {
    if (session.accountId === accountId && session.status === "active") {
      terminateSession(session, "replaced");
    }
  }

  const id = crypto.randomUUID();
  const token = randomToken();
  const session = {
    id,
    accountId,
    token,
    createdAt: Date.now(),
    expiresAt: Date.now() + TTL_MS,
    status: "active",
    phone: null
  };
  sessions.set(id, session);

  setTimeout(() => {
    const current = sessions.get(id);
    if (current && current.status === "active" && Date.now() >= current.expiresAt) {
      terminateSession(current, "expired");
    }
  }, TTL_MS + 100);

  return session;
}

function findByToken(token) {
  for (const session of sessions.values()) {
    if (session.token === token) return session;
  }
  return null;
}

function assertLive(session) {
  if (!session) return { ok: false, code: 404, error: "Link session not found." };
  if (session.status !== "active") return { ok: false, code: 410, error: "This QR has been terminated." };
  if (Date.now() >= session.expiresAt) {
    terminateSession(session, "expired");
    return { ok: false, code: 410, error: "This QR has expired." };
  }
  return { ok: true };
}

app.get("/api/link/new", async (req, res) => {
  // Demo account. Replace with the authenticated desktop user's account ID.
  const accountId = String(req.query.accountId || "demo-account");

  const session = createSession(accountId);
  const base = getLanHost(req);

  // The QR only carries a short-lived opaque link token.
  // It does NOT carry access/refresh tokens or a code for the phone to display.
  const linkUrl = `${base}/phone/link/${encodeURIComponent(session.token)}`;

  const qrDataUrl = await QRCode.toDataURL(linkUrl, {
    width: 440,
    margin: 1,
    errorCorrectionLevel: "M",
    color: { dark: "#07101f", light: "#ffffff" }
  });

  res.json({
    sessionId: session.id,
    expiresAt: session.expiresAt,
    ttlSeconds: 60,
    linkUrl,
    qrDataUrl
  });
});

app.get("/api/link/:token", (req, res) => {
  const session = findByToken(req.params.token);
  const result = assertLive(session);
  if (!result.ok) return res.status(result.code).json(result);

  res.json({
    valid: true,
    accountName: "Alex Rogers",
    accountHint: "alex@secure.com",
    expiresAt: session.expiresAt
  });
});

app.post("/api/link/:token/confirm", (req, res) => {
  const session = findByToken(req.params.token);
  const result = assertLive(session);
  if (!result.ok) return res.status(result.code).json(result);

  // In production this endpoint MUST be protected by the phone's existing
  // authenticated session / passkey / biometric flow.
  session.phone = {
    userAgent: req.headers["user-agent"] || "phone",
    confirmedAt: Date.now()
  };
  session.status = "linking";

  broadcast(session.id, { type: "PHONE_CONFIRMED" });

  // Demo Section 7 registration.
  // Replace this with the real device registration call.
  setTimeout(() => {
    const current = sessions.get(session.id);
    if (!current || current.status !== "linking") return;

    current.status = "linked";
    current.linkedAt = Date.now();

    // QR-1.3: mint Web its own device identity right now. This is what
    // Web uses from here on to talk to the backend directly — it is not
    // derived from, or dependent on, the phone's connection.
    const deviceToken = randomToken();
    const deviceId = crypto.randomUUID();
    devices.set(deviceToken, {
      deviceId,
      accountId: current.accountId,
      linkedAt: current.linkedAt
    });

    // Never send real credentials in a QR or public page.
    // Production: push tokens over the authenticated linking channel,
    // and issue a real device/session token instead of this demo one.
    broadcast(current.id, {
      type: "ACCOUNT_LINKED",
      device: "Phone",
      linkedAt: current.linkedAt,
      deviceToken
    });
  }, 1200);

  res.json({ ok: true, state: "linking" });
});

// QR-1.3: Web's independent messaging path. No parameter here is ever
// the phone's session, socket, or online status — only Web's own token.
app.get("/api/device/:deviceToken/messages", requireDevice, (req, res) => {
  res.json({ messages: getMessages(req.device.accountId) });
});

app.post("/api/device/:deviceToken/messages", requireDevice, (req, res) => {
  const text = String((req.body && req.body.text) || "").slice(0, 4000).trim();
  if (!text) return res.status(400).json({ error: "Message text required." });

  const list = getMessages(req.device.accountId);
  const msg = { id: crypto.randomUUID(), from: "web", text, at: Date.now() };
  list.push(msg);

  broadcastToAccountDevices(req.device.accountId, { type: "MESSAGE", message: msg });

  // Demo-only: proves the *receive* side also works with no phone
  // involved — a real backend would push messages from other users
  // through this same deviceToken channel.
  setTimeout(() => {
    const reply = {
      id: crypto.randomUUID(),
      from: "contact",
      text: "(mock backend) received: " + text,
      at: Date.now()
    };
    list.push(reply);
    broadcastToAccountDevices(req.device.accountId, { type: "MESSAGE", message: reply });
  }, 900);

  res.json({ ok: true, message: msg });
});

app.get("/phone/link/:token", (req, res) => {
  res.send(fs.readFileSync(path.join(__dirname, "phone.html"), "utf8"));
});

app.get("/", (req, res) => {
  res.send(fs.readFileSync(path.join(__dirname, "desktop.html"), "utf8"));
});

wss.on("connection", (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  // QR-1.3: this is Web's permanent, independent channel. It is keyed
  // only by deviceToken — it doesn't exist inside `sessions`, doesn't
  // expire at 60s, and has no reference to the phone at all.
  const deviceToken = url.searchParams.get("deviceToken");
  if (deviceToken) {
    const device = devices.get(deviceToken);
    if (!device) { closeSocket(ws); return; }

    const previous = deviceSockets.get(deviceToken);
    if (previous) closeSocket(previous);
    deviceSockets.set(deviceToken, ws);

    ws.on("close", () => {
      if (deviceSockets.get(deviceToken) === ws) deviceSockets.delete(deviceToken);
    });
    return;
  }

  const sessionId = url.searchParams.get("sessionId");

  if (!sessionId || !sessions.has(sessionId)) {
    closeSocket(ws);
    return;
  }

  const session = sessions.get(sessionId);
  if (!assertLive(session).ok) {
    ws.send(JSON.stringify({ type: "QR_TERMINATED", reason: session.terminateReason || "invalid" }));
    closeSocket(ws);
    return;
  }

  const previous = desktopSockets.get(sessionId);
  if (previous) closeSocket(previous);

  desktopSockets.set(sessionId, ws);

  ws.on("close", () => {
    if (desktopSockets.get(sessionId) === ws) desktopSockets.delete(sessionId);
  });
});

setInterval(() => {
  const now = Date.now();
  for (const session of sessions.values()) {
    if (session.status === "active" && now >= session.expiresAt) {
      terminateSession(session, "expired");
    }
  }
}, 1000);

server.listen(PORT, HOST, () => {
  console.log(`Liquid Glass Account Linker running on http://localhost:${PORT}`);
  console.log(`For phone testing on your LAN, set PUBLIC_BASE_URL to your computer's LAN URL.`);
});
