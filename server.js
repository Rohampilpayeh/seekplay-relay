/**
 * SeekPlay relay (Node/WebSocket edition).
 *
 * Pairs one host with one guest per WebSocket slot and forwards frames without
 * inspecting them. SeekPlay's own Ed25519/X25519 handshake and
 * ChaCha20-Poly1305 session run end to end above this relay, so the relay
 * cannot read chats, files, room state or media.
 *
 * Routes:
 *   GET /ws?room=CODE&role=control&key=...   host control channel
 *   GET /ws?room=CODE&role=host&slot=...     host data channel for one guest
 *   GET /ws?room=CODE&role=guest&token=...   guest data channel
 *   GET /status?room=CODE                    {"host": boolean, "guests": n}
 *   GET /health                              ok
 */

import http from "node:http";
import { randomUUID } from "node:crypto";
import { WebSocket, WebSocketServer } from "ws";

const PORT = Number(process.env.PORT || 3000);
const MAX_GUESTS = 32;
const CONTROL_GRACE_MS = 5 * 60 * 1000;
const ROOM_IDLE_MS = 15 * 60 * 1000;
const MAX_PENDING = 64;
const MAX_PAYLOAD = 64 * 1024 * 1024;

/** room code -> room state */
const rooms = new Map();

function normalizeRoom(value) {
  return String(value || "")
    .toUpperCase()
    .replace(/[^A-Z0-9-]/g, "")
    .slice(0, 32);
}

function newRoom() {
  return {
    controls: new Set(),
    controlKey: "",
    controlSeenAt: 0,
    guests: new Map(), // slot -> ws
    hosts: new Map(), // slot -> ws
    pending: new Map(), // slot -> [{data, isBinary}]
    touchedAt: Date.now(),
  };
}

function getRoom(code) {
  let room = rooms.get(code);
  if (!room) {
    room = newRoom();
    rooms.set(code, room);
  }
  room.touchedAt = Date.now();
  return room;
}

function touch(room) {
  room.touchedAt = Date.now();
}

function safeClose(ws, code, reason) {
  // Do not close/terminate immediately. Render's proxy holds back the last
  // outbound message for several seconds when the origin socket goes away, and
  // it does not reliably forward a server-initiated close handshake at all.
  // The text control frame sent before this call is what tells the app to
  // disconnect; leave the socket for the client to close, with a bounded
  // fallback for clients that never do.
  const timer = setTimeout(() => {
    try {
      ws.terminate();
    } catch {
      // Already gone.
    }
  }, 15000);
  timer.unref();
}

function sendJson(ws, value) {
  try {
    ws.send(JSON.stringify(value));
  } catch {
    // Socket is closing; close events handle cleanup.
  }
}

function reject(socket, status, text) {
  const body = `${text}\n`;
  socket.write(
    `HTTP/1.1 ${status} ${http.STATUS_CODES[status] || "Error"}\r\n` +
      "Connection: close\r\n" +
      "Content-Type: text/plain; charset=utf-8\r\n" +
      `Content-Length: ${Buffer.byteLength(body)}\r\n` +
      "\r\n" +
      body,
  );
  socket.destroy();
}

function roomIsEmpty(room) {
  return room.controls.size === 0 && room.guests.size === 0 && room.hosts.size === 0;
}

function pairSockets(room, ws, role, slot) {
  ws.on("message", (data, isBinary) => {
    touch(room);
    const partner = role === "host" ? room.guests.get(slot) : room.hosts.get(slot);
    if (!partner || partner.readyState !== WebSocket.OPEN) {
      // The peer is not attached yet. Hold the frames instead of dropping the
      // connection, otherwise the guest's first handshake is lost.
      const queue = room.pending.get(slot) || [];
      if (queue.length < MAX_PENDING) {
        queue.push({ data, isBinary });
        room.pending.set(slot, queue);
      }
      return;
    }
    try {
      partner.send(data, { binary: isBinary }, (error) => {
        if (error) safeClose(ws, 1011, "relay error");
      });
    } catch {
      safeClose(ws, 1011, "relay error");
    }
  });

  const drop = (code, reason) => {
    touch(room);
    console.log(`close ${role} slot=${slot} -> ${code} ${reason}`);
    room.pending.delete(slot);
    if (role === "host") {
      if (room.hosts.get(slot) === ws) room.hosts.delete(slot);
      const guest = room.guests.get(slot);
      if (guest) {
        // Data frames are binary, so this text frame is unambiguous relay
        // control for the app. Render's proxy does not reliably forward a
        // server-initiated close, but it forwards this message immediately.
        sendJson(guest, { type: "peer_closed", reason: code === 1011 ? "relay_error" : "peer_disconnected" });
        safeClose(guest, code, reason);
      }
    } else {
      if (room.guests.get(slot) === ws) room.guests.delete(slot);
      const host = room.hosts.get(slot);
      if (host) {
        sendJson(host, { type: "peer_closed", reason: code === 1011 ? "relay_error" : "peer_disconnected" });
        safeClose(host, code, reason);
      }
    }
  };
  ws.on("close", () => drop(1001, "peer disconnected"));
  ws.on("error", () => drop(1011, "peer disconnected"));
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url || "/", "http://localhost");
  if (url.pathname === "/health") {
    res.writeHead(200, { "content-type": "text/plain", "cache-control": "no-store" });
    res.end("ok");
    return;
  }
  if (url.pathname === "/status") {
    const code = normalizeRoom(url.searchParams.get("room"));
    if (!code) {
      res.writeHead(400, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: "missing room" }));
      return;
    }
    const room = rooms.get(code);
    res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
    res.end(
      JSON.stringify({
        host: Boolean(room && room.controls.size > 0),
        guests: room ? room.guests.size : 0,
      }),
    );
    return;
  }
  if (url.pathname === "/ws") {
    res.writeHead(426, { "content-type": "text/plain" });
    res.end("expected websocket");
    return;
  }
  res.writeHead(200, { "content-type": "text/plain" });
  res.end("SeekPlay relay");
});

const wss = new WebSocketServer({
  noServer: true,
  maxPayload: MAX_PAYLOAD,
  perMessageDeflate: false,
});

server.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url || "/", "http://localhost");
  if (url.pathname !== "/ws") {
    reject(socket, 404, "not found");
    return;
  }
  const code = normalizeRoom(url.searchParams.get("room"));
  if (!code) {
    reject(socket, 400, "missing room");
    return;
  }
  const role = url.searchParams.get("role") || "";
  const room = getRoom(code);
  let slot = "";

  if (role === "control") {
    const key = url.searchParams.get("key") || "";
    if (!key) {
      reject(socket, 400, "missing key");
      return;
    }
    if (room.controlKey && room.controlKey !== key) {
      if (Date.now() - room.controlSeenAt < CONTROL_GRACE_MS) {
        reject(socket, 403, "control key mismatch");
        return;
      }
    }
    room.controlKey = key;
    room.controlSeenAt = Date.now();
  } else if (role === "guest") {
    if (room.guests.size >= MAX_GUESTS) {
      // Accept first so the app can read the structured error before close.
      wss.handleUpgrade(req, socket, head, (ws) => {
        sendJson(ws, { type: "error", reason: "room_full" });
        safeClose(ws, 4006, "room full");
      });
      return;
    }
    if (room.controls.size === 0) {
      wss.handleUpgrade(req, socket, head, (ws) => {
        sendJson(ws, { type: "error", reason: "host_offline" });
        safeClose(ws, 4005, "host offline");
      });
      return;
    }
    slot = randomUUID();
  } else if (role === "host") {
    slot = url.searchParams.get("slot") || "";
    if (!room.guests.has(slot)) {
      wss.handleUpgrade(req, socket, head, (ws) => {
        sendJson(ws, { type: "error", reason: "guest_gone" });
        safeClose(ws, 4004, "guest gone");
      });
      return;
    }
    if (room.hosts.has(slot)) {
      // Guest notifications can be repeated when a control socket reconnects.
      // Keep the established pair intact instead of attaching a duplicate host
      // whose later close event would tear down the guest as well.
      wss.handleUpgrade(req, socket, head, (ws) => {
        sendJson(ws, { type: "error", reason: "slot_in_use" });
        safeClose(ws, 4009, "slot already attached");
      });
      return;
    }
  } else {
    reject(socket, 400, "unknown role");
    return;
  }

  wss.handleUpgrade(req, socket, head, (ws) => {
    touch(room);
    console.log(`open ${role} room=${code} slot=${slot}`);
    ws.isAlive = true;
    ws.on("pong", () => {
      ws.isAlive = true;
      touch(room);
    });

    if (role === "control") {
      room.controls.add(ws);
      // A host that reconnects should still see guests waiting for a data socket.
      // Do not replay an already-paired guest: a second host for the same slot can
      // otherwise replace the app's good connection and disconnect the guest when
      // the older socket closes.
      for (const [guestSlot] of room.guests) {
        if (!room.hosts.has(guestSlot)) {
          sendJson(ws, { type: "guest", slot: guestSlot });
        }
      }
      ws.on("close", (closeCode) => {
        console.log(`close control room=${code} code=${closeCode}`);
        room.controls.delete(ws);
        touch(room);
      });
      ws.on("error", (error) => {
        console.log(`error control room=${code}: ${error.message}`);
        room.controls.delete(ws);
        touch(room);
      });
      return;
    }

    if (role === "guest") {
      room.guests.set(slot, ws);
      for (const control of room.controls) {
        sendJson(control, { type: "guest", slot });
      }
    } else {
      room.hosts.set(slot, ws);
      // Flush anything the guest sent while it waited for this host socket.
      const queued = room.pending.get(slot) || [];
      room.pending.delete(slot);
      for (const message of queued) {
        ws.send(message.data, { binary: message.isBinary });
      }
    }
    pairSockets(room, ws, role, slot);
  });
});

// Keep connections alive through proxies and reap dead sockets. This also gives
// Render regular connection activity while a room is open.
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    try {
      ws.ping();
    } catch {
      ws.terminate();
    }
  }
}, 30000);
heartbeat.unref();

// Rooms are in-memory only. Drop idle rooms so codes and keys do not grow
// without bound on the small free instance.
const sweeper = setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    if (roomIsEmpty(room) && now - room.touchedAt > ROOM_IDLE_MS) {
      rooms.delete(code);
    }
  }
}, 60000);
sweeper.unref();

server.listen(PORT, "0.0.0.0", () => {
  console.log(`SeekPlay relay listening on :${PORT}`);
});
