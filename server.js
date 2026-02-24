const express = require("express");
const http = require("http");
const socketIO = require("socket.io");
const mediasoup = require("mediasoup");
const cors = require("cors");
const os = require("os");

const app = express();
app.use(cors({ origin: "*" }));
app.use(express.json());

const server = http.createServer(app);

const io = socketIO(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
  },
  pingInterval: 10000,
  pingTimeout: 5000,
});

// ─── Auto-detect LAN IP if ANNOUNCED_IP is not set ───────────────────────────

function getLocalLanIp() {
  const interfaces = os.networkInterfaces();
  for (const name of Object.keys(interfaces)) {
    for (const iface of interfaces[name]) {
      // Skip internal (loopback) and non-IPv4 addresses
      if (iface.family === "IPv4" && !iface.internal) {
        return iface.address;
      }
    }
  }
  return "127.0.0.1";
}

const ANNOUNCED_IP = process.env.ANNOUNCED_IP || getLocalLanIp();
console.log(`📡 Using ANNOUNCED_IP: ${ANNOUNCED_IP}`);

// ─── State ───────────────────────────────────────────────────────────────────

let worker;
let router;

// userId (number) -> { socketId, socket }
const onlineUsers = new Map();

// callId -> { callerId, calleeId, callerName, calleeName, conversationId, status, room, createdAt }
const activeCalls = new Map();

// ─── Stale call cleanup interval (every 30 seconds) ─────────────────────────

const STALE_CALL_TIMEOUT_MS = 60000; // 60 seconds for stuck calls
const RINGING_TIMEOUT_MS = 45000; // 45 seconds for unanswered calls

setInterval(() => {
  const now = Date.now();
  for (const [callId, call] of activeCalls.entries()) {
    const age = now - call.createdAt;

    // Clean up ringing calls that exceeded the ringing timeout
    if (call.status === "ringing" && age > RINGING_TIMEOUT_MS + 5000) {
      console.log(
        `🧹 Cleaning stale ringing call ${callId} (age: ${Math.round(age / 1000)}s)`,
      );
      cleanupCallById(callId, "stale_ringing");
      continue;
    }

    // Clean up active calls with no transports (media never connected)
    if (call.status === "active" && age > STALE_CALL_TIMEOUT_MS) {
      const hasAnyTransport = checkCallHasTransports(call);
      if (!hasAnyTransport) {
        console.log(
          `🧹 Cleaning stale active call ${callId} with no transports (age: ${Math.round(age / 1000)}s)`,
        );
        cleanupCallById(callId, "stale_no_transport");
        continue;
      }
    }

    // Clean up any call older than 2 hours (safety net)
    if (age > 2 * 60 * 60 * 1000) {
      console.log(
        `🧹 Cleaning very old call ${callId} (age: ${Math.round(age / 1000)}s)`,
      );
      cleanupCallById(callId, "max_age_exceeded");
    }
  }
}, 30000);

function checkCallHasTransports(call) {
  if (!call.room) return false;
  for (const peer of call.room.peers.values()) {
    if (peer.producerTransport || peer.consumerTransport) {
      return true;
    }
  }
  return false;
}

function cleanupCallById(callId, reason) {
  const call = activeCalls.get(callId);
  if (!call) return;

  // Notify both parties
  const callerConn = onlineUsers.get(call.callerId);
  if (callerConn) {
    callerConn.socket.emit("call:ended", {
      callId,
      endedBy: "server",
      reason: reason || "cleanup",
    });
  }

  const calleeConn = onlineUsers.get(call.calleeId);
  if (calleeConn) {
    calleeConn.socket.emit("call:ended", {
      callId,
      endedBy: "server",
      reason: reason || "cleanup",
    });
  }

  try {
    if (call.room) call.room.close();
  } catch (e) {
    /* ignore */
  }
  activeCalls.delete(callId);
  console.log(
    `🗑️  Call ${callId} removed from activeCalls (reason: ${reason}). Active calls: ${activeCalls.size}`,
  );
}

// ─── Mediasoup Settings ──────────────────────────────────────────────────────

const mediasoupSettings = {
  worker: {
    rtcMinPort: 10000,
    rtcMaxPort: 10100,
    logLevel: "warn",
    logTags: ["info", "ice", "dtls", "rtp", "srtp", "rtcp"],
  },
  router: {
    mediaCodecs: [
      {
        kind: "audio",
        mimeType: "audio/opus",
        clockRate: 48000,
        channels: 2,
      },
    ],
  },
  webRtcTransport: {
    listenIps: [
      {
        ip: "0.0.0.0",
        announcedIp: ANNOUNCED_IP,
      },
    ],
    enableUdp: true,
    enableTcp: true,
    preferUdp: true,
    initialAvailableOutgoingBitrate: 800000,
  },
};

// ─── Per-peer state within a call ────────────────────────────────────────────

class PeerMedia {
  constructor(userId) {
    this.userId = userId;
    this.producerTransport = null;
    this.consumerTransport = null;
    this.producer = null;
    this.consumers = [];
  }

  close() {
    try {
      if (this.producer) this.producer.close();
    } catch (e) {
      /* ignore */
    }
    this.producer = null;

    for (const c of this.consumers) {
      try {
        c.close();
      } catch (e) {
        /* ignore */
      }
    }
    this.consumers = [];

    try {
      if (this.producerTransport) this.producerTransport.close();
    } catch (e) {
      /* ignore */
    }
    this.producerTransport = null;

    try {
      if (this.consumerTransport) this.consumerTransport.close();
    } catch (e) {
      /* ignore */
    }
    this.consumerTransport = null;
  }
}

class CallRoom {
  constructor(callId) {
    this.callId = callId;
    this.peers = new Map(); // userId -> PeerMedia
  }

  addPeer(userId) {
    if (!this.peers.has(userId)) {
      this.peers.set(userId, new PeerMedia(userId));
    }
    return this.peers.get(userId);
  }

  getPeer(userId) {
    return this.peers.get(userId);
  }

  close() {
    for (const peer of this.peers.values()) {
      peer.close();
    }
    this.peers.clear();
  }
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

function generateCallId() {
  return `call_${Date.now()}_${Math.random().toString(36).substring(2, 9)}`;
}

function decodeJwtPayload(token) {
  try {
    const parts = token.split(".");
    if (parts.length !== 3) return null;
    const base64Url = parts[1];
    const base64 = base64Url.replace(/-/g, "+").replace(/_/g, "/");
    const json = Buffer.from(base64, "base64").toString("utf-8");
    return JSON.parse(json);
  } catch (e) {
    console.error("JWT decode error:", e.message);
    return null;
  }
}

function getUserIdFromSocket(socket) {
  return socket.userId || null;
}

function findCallByUserId(userId) {
  for (const [callId, call] of activeCalls.entries()) {
    if (
      (call.callerId === userId || call.calleeId === userId) &&
      (call.status === "ringing" || call.status === "active")
    ) {
      return { callId, call };
    }
  }
  return null;
}

function findAllCallsByUserId(userId) {
  const results = [];
  for (const [callId, call] of activeCalls.entries()) {
    if (call.callerId === userId || call.calleeId === userId) {
      results.push({ callId, call });
    }
  }
  return results;
}

// ─── Mediasoup Init ──────────────────────────────────────────────────────────

async function initMediasoup() {
  worker = await mediasoup.createWorker(mediasoupSettings.worker);

  worker.on("died", () => {
    console.error("Mediasoup worker died! Restarting in 2 seconds...");
    setTimeout(() => initMediasoup(), 2000);
  });

  router = await worker.createRouter({
    mediaCodecs: mediasoupSettings.router.mediaCodecs,
  });

  console.log("✅ Mediasoup worker and router ready");
  console.log(
    `   Router RTP capabilities codecs: ${router.rtpCapabilities.codecs.map((c) => c.mimeType).join(", ")}`,
  );
}

async function createWebRtcTransport() {
  const transport = await router.createWebRtcTransport(
    mediasoupSettings.webRtcTransport,
  );

  transport.on("dtlsstatechange", (dtlsState) => {
    console.log(`  Transport ${transport.id} DTLS state: ${dtlsState}`);
    if (dtlsState === "closed" || dtlsState === "failed") {
      console.log(
        `  Transport ${transport.id} closing due to DTLS ${dtlsState}`,
      );
      transport.close();
    }
  });

  transport.on("icestatechange", (iceState) => {
    console.log(`  Transport ${transport.id} ICE state: ${iceState}`);
  });

  transport.on("close", () => {
    console.log(`  Transport ${transport.id} closed`);
  });

  return transport;
}

// ─── Socket.IO ───────────────────────────────────────────────────────────────

io.use((socket, next) => {
  // Extract user info from token query param
  const token = socket.handshake.query.token || socket.handshake.auth.token;
  if (!token) {
    console.log("No token provided, allowing anonymous connection");
    return next();
  }

  const payload = decodeJwtPayload(token);
  if (payload && payload.user_id) {
    socket.userId = parseInt(payload.user_id);
    console.log(`Authenticated user ${socket.userId}`);
    return next();
  }

  // Also accept userId directly (for dev/testing)
  const userId = socket.handshake.query.userId;
  if (userId) {
    socket.userId = parseInt(userId);
    console.log(`User identified by query param: ${socket.userId}`);
    return next();
  }

  console.log("Could not identify user from token");
  return next(new Error("Authentication failed"));
});

io.on("connection", (socket) => {
  const userId = getUserIdFromSocket(socket);

  if (userId) {
    // Register user as online
    const existing = onlineUsers.get(userId);
    if (existing && existing.socketId !== socket.id) {
      // Disconnect old socket if same user reconnects
      console.log(
        `👤 User ${userId} reconnecting — disconnecting old socket ${existing.socketId}`,
      );
      try {
        existing.socket.disconnect(true);
      } catch (e) {
        /* ignore */
      }
    }
    onlineUsers.set(userId, { socketId: socket.id, socket });
    console.log(
      `👤 User ${userId} connected (socket: ${socket.id}). Online: ${onlineUsers.size}`,
    );
  }

  // ── Health check ─────────────────────────────────────────────────────

  socket.on("ping", (callback) => {
    if (typeof callback === "function") callback({ pong: true });
  });

  // ── Get Router RTP Capabilities ──────────────────────────────────

  socket.on("getRouterRtpCapabilities", (data, callback) => {
    // Handle both (callback) and (data, callback) signatures
    if (typeof data === "function") {
      callback = data;
    }
    if (!router) {
      return callback({ error: "Router not ready" });
    }
    callback({ rtpCapabilities: router.rtpCapabilities });
  });

  // ── Force Cleanup — client requests to clear any stale calls ─────

  socket.on("call:forceCleanup", (data, callback) => {
    if (!userId) {
      return callback && callback({ error: "Not authenticated" });
    }

    console.log(`🧹 Force cleanup requested by user ${userId}`);
    const userCalls = findAllCallsByUserId(userId);
    let cleaned = 0;

    for (const { callId } of userCalls) {
      cleanupCallById(callId, "force_cleanup");
      cleaned++;
    }

    console.log(
      `🧹 Force cleanup: removed ${cleaned} calls for user ${userId}`,
    );
    callback && callback({ cleaned, status: "ok" });
  });

  // ── Initiate Call ────────────────────────────────────────────────

  socket.on("call:initiate", (data, callback) => {
    const callerId = userId;
    const { calleeId, callerName, conversationId } = data;

    if (!callerId) {
      return callback && callback({ error: "Not authenticated" });
    }

    if (!calleeId || callerId === calleeId) {
      return callback && callback({ error: "Invalid callee" });
    }

    // Check if caller is already in a call
    const existingCall = findCallByUserId(callerId);
    if (existingCall) {
      // Auto-cleanup stale calls (older than 30s with no transports)
      const age = Date.now() - existingCall.call.createdAt;
      const hasTransports = checkCallHasTransports(existingCall.call);

      if (age > 30000 && !hasTransports) {
        console.log(
          `🧹 Auto-cleaning stale call ${existingCall.callId} for caller ${callerId} before new call`,
        );
        cleanupCallById(existingCall.callId, "auto_cleanup_before_new_call");
      } else {
        return callback && callback({ error: "You are already in a call" });
      }
    }

    // Check if callee is already in a call
    const calleeExistingCall = findCallByUserId(calleeId);
    if (calleeExistingCall) {
      const age = Date.now() - calleeExistingCall.call.createdAt;
      const hasTransports = checkCallHasTransports(calleeExistingCall.call);

      if (age > 30000 && !hasTransports) {
        console.log(
          `🧹 Auto-cleaning stale call ${calleeExistingCall.callId} for callee ${calleeId} before new call`,
        );
        cleanupCallById(
          calleeExistingCall.callId,
          "auto_cleanup_before_new_call",
        );
      } else {
        return callback && callback({ error: "User is busy on another call" });
      }
    }

    const callId = generateCallId();
    const callRoom = new CallRoom(callId);

    const callData = {
      callerId,
      calleeId,
      callerName: callerName || `User ${callerId}`,
      conversationId: conversationId || null,
      status: "ringing",
      room: callRoom,
      createdAt: Date.now(),
    };

    activeCalls.set(callId, callData);

    console.log(
      `📞 Call initiated: ${callId} | ${callerId} -> ${calleeId} | Active calls: ${activeCalls.size}`,
    );

    // Notify callee
    const calleeConnection = onlineUsers.get(calleeId);
    if (calleeConnection) {
      calleeConnection.socket.emit("call:incoming", {
        callId,
        callerId,
        callerName: callData.callerName,
        conversationId: callData.conversationId,
      });
    } else {
      // Callee is offline
      activeCalls.delete(callId);
      callRoom.close();
      return callback && callback({ error: "User is offline" });
    }

    // Auto-timeout ringing after 45 seconds
    setTimeout(() => {
      const call = activeCalls.get(callId);
      if (call && call.status === "ringing") {
        console.log(`⏰ Call ${callId} timed out (no answer)`);

        // Notify both parties
        const callerConn = onlineUsers.get(call.callerId);
        if (callerConn) {
          callerConn.socket.emit("call:timeout", { callId });
        }

        const calleeConn = onlineUsers.get(call.calleeId);
        if (calleeConn) {
          calleeConn.socket.emit("call:timeout", { callId });
        }

        call.room.close();
        activeCalls.delete(callId);
        console.log(
          `🗑️  Timed out call ${callId} removed. Active calls: ${activeCalls.size}`,
        );
      }
    }, RINGING_TIMEOUT_MS);

    callback && callback({ callId, status: "ringing" });
  });

  // ── Accept Call ──────────────────────────────────────────────────

  socket.on("call:accept", (data, callback) => {
    const { callId } = data;
    const call = activeCalls.get(callId);

    if (!call) {
      return callback && callback({ error: "Call not found" });
    }

    if (call.calleeId !== userId) {
      return (
        callback && callback({ error: "Not authorized to accept this call" })
      );
    }

    if (call.status !== "ringing") {
      return callback && callback({ error: "Call is no longer ringing" });
    }

    call.status = "active";
    console.log(`✅ Call ${callId} accepted by user ${userId}`);

    // Add both peers to the room
    call.room.addPeer(call.callerId);
    call.room.addPeer(call.calleeId);

    // Notify caller that call was accepted
    const callerConn = onlineUsers.get(call.callerId);
    if (callerConn) {
      callerConn.socket.emit("call:accepted", { callId });
    }

    callback && callback({ status: "accepted" });
  });

  // ── Reject Call ──────────────────────────────────────────────────

  socket.on("call:reject", (data, callback) => {
    const { callId } = data;
    const call = activeCalls.get(callId);

    if (!call) {
      return callback && callback({ error: "Call not found" });
    }

    if (call.calleeId !== userId) {
      return (
        callback && callback({ error: "Not authorized to reject this call" })
      );
    }

    console.log(`❌ Call ${callId} rejected by user ${userId}`);

    // Notify caller
    const callerConn = onlineUsers.get(call.callerId);
    if (callerConn) {
      callerConn.socket.emit("call:rejected", { callId });
    }

    call.room.close();
    activeCalls.delete(callId);
    console.log(
      `🗑️  Rejected call ${callId} removed. Active calls: ${activeCalls.size}`,
    );

    callback && callback({ status: "rejected" });
  });

  // ── End Call ──────────────────────────────────────────────────────

  socket.on("call:end", (data, callback) => {
    const { callId } = data;
    const call = activeCalls.get(callId);

    if (!call) {
      // Call already cleaned up — not an error for the client
      console.log(`📴 call:end for ${callId} — already removed (this is OK)`);
      return callback && callback({ status: "ended" });
    }

    if (call.callerId !== userId && call.calleeId !== userId) {
      return callback && callback({ error: "Not part of this call" });
    }

    console.log(`📴 Call ${callId} ended by user ${userId}`);

    // Notify the other party
    const otherUserId =
      call.callerId === userId ? call.calleeId : call.callerId;
    const otherConn = onlineUsers.get(otherUserId);
    if (otherConn) {
      otherConn.socket.emit("call:ended", {
        callId,
        endedBy: userId,
      });
    }

    call.room.close();
    activeCalls.delete(callId);
    console.log(
      `🗑️  Ended call ${callId} removed. Active calls: ${activeCalls.size}`,
    );

    callback && callback({ status: "ended" });
  });

  // ── Create WebRTC Transport ──────────────────────────────────────

  socket.on("createTransport", async (data, callback) => {
    try {
      const { callId, direction } = data; // direction: "send" | "recv"
      const call = activeCalls.get(callId);

      if (!call) {
        return callback({ error: "Call not found" });
      }

      if (call.status !== "active") {
        return callback({ error: `Call not active (status: ${call.status})` });
      }

      const peer = call.room.getPeer(userId);
      if (!peer) {
        return callback({ error: "Not part of this call room" });
      }

      const transport = await createWebRtcTransport();

      if (direction === "send") {
        // Close existing send transport if any
        if (peer.producerTransport) {
          try {
            peer.producerTransport.close();
          } catch (e) {
            /* ignore */
          }
        }
        peer.producerTransport = transport;
      } else {
        // Close existing recv transport if any
        if (peer.consumerTransport) {
          try {
            peer.consumerTransport.close();
          } catch (e) {
            /* ignore */
          }
        }
        peer.consumerTransport = transport;
      }

      console.log(
        `🔌 Transport created for user ${userId}: ${direction} (${transport.id}) in call ${callId}`,
      );

      callback({
        id: transport.id,
        iceParameters: transport.iceParameters,
        iceCandidates: transport.iceCandidates,
        dtlsParameters: transport.dtlsParameters,
      });
    } catch (error) {
      console.error("createTransport error:", error);
      callback({ error: error.message });
    }
  });

  // ── Connect Transport ────────────────────────────────────────────────

  socket.on("connectTransport", async (data, callback) => {
    try {
      const { callId, direction, dtlsParameters } = data;
      const call = activeCalls.get(callId);

      if (!call) {
        return callback && callback({ error: "Call not found" });
      }

      if (call.status !== "active") {
        return (
          callback &&
          callback({ error: `Call not active (status: ${call.status})` })
        );
      }

      const peer = call.room.getPeer(userId);
      if (!peer) {
        return callback && callback({ error: "Not in call room" });
      }

      const transport =
        direction === "send" ? peer.producerTransport : peer.consumerTransport;

      if (!transport) {
        return (
          callback && callback({ error: `No ${direction} transport found` })
        );
      }

      await transport.connect({ dtlsParameters });
      console.log(
        `🔗 Transport connected for user ${userId}: ${direction} in call ${callId}`,
      );
      callback && callback({ connected: true });
    } catch (error) {
      console.error("connectTransport error:", error);
      callback && callback({ error: error.message });
    }
  });

  // ── Produce (send audio) ─────────────────────────────────────────────

  socket.on("produce", async (data, callback) => {
    try {
      const { callId, kind, rtpParameters } = data;
      const call = activeCalls.get(callId);

      if (!call) {
        return callback({ error: "Call not found" });
      }

      if (call.status !== "active") {
        return callback({ error: `Call not active (status: ${call.status})` });
      }

      const peer = call.room.getPeer(userId);
      if (!peer || !peer.producerTransport) {
        return callback({ error: "No producer transport" });
      }

      // Close existing producer if any (prevents stale producers)
      if (peer.producer) {
        try {
          peer.producer.close();
        } catch (e) {
          /* ignore */
        }
        peer.producer = null;
      }

      const producer = await peer.producerTransport.produce({
        kind,
        rtpParameters,
      });

      peer.producer = producer;

      producer.on("transportclose", () => {
        console.log(
          `🎤 Producer transport closed for user ${userId} in call ${callId}`,
        );
        producer.close();
        peer.producer = null;
      });

      console.log(
        `🎤 User ${userId} producing ${kind} in call ${callId} (producer: ${producer.id})`,
      );

      // Notify the other peer so they can consume
      const otherUserId =
        call.callerId === userId ? call.calleeId : call.callerId;
      const otherConn = onlineUsers.get(otherUserId);
      if (otherConn) {
        otherConn.socket.emit("call:newProducer", {
          callId,
          producerId: producer.id,
          producerUserId: userId,
        });
      }

      callback({ id: producer.id });
    } catch (error) {
      console.error("produce error:", error);
      callback({ error: error.message });
    }
  });

  // ── Consume (receive audio) ──────────────────────────────────────────

  socket.on("consume", async (data, callback) => {
    try {
      const { callId, producerId, rtpCapabilities } = data;
      const call = activeCalls.get(callId);

      if (!call) {
        return callback({ error: "Call not found" });
      }

      if (call.status !== "active") {
        return callback({ error: `Call not active (status: ${call.status})` });
      }

      if (
        !router.canConsume({
          producerId,
          rtpCapabilities,
        })
      ) {
        return callback({
          error: "Cannot consume — incompatible RTP capabilities",
        });
      }

      const peer = call.room.getPeer(userId);
      if (!peer || !peer.consumerTransport) {
        return callback({ error: "No consumer transport" });
      }

      const consumer = await peer.consumerTransport.consume({
        producerId,
        rtpCapabilities,
        paused: false,
      });

      peer.consumers.push(consumer);

      consumer.on("transportclose", () => {
        console.log(
          `🔊 Consumer transport closed for user ${userId} in call ${callId}`,
        );
        consumer.close();
        const idx = peer.consumers.indexOf(consumer);
        if (idx !== -1) peer.consumers.splice(idx, 1);
      });

      consumer.on("producerclose", () => {
        console.log(
          `🔊 Producer closed, closing consumer for user ${userId} in call ${callId}`,
        );
        consumer.close();
        const idx = peer.consumers.indexOf(consumer);
        if (idx !== -1) peer.consumers.splice(idx, 1);
      });

      console.log(
        `🔊 User ${userId} consuming producer ${producerId} in call ${callId} (consumer: ${consumer.id})`,
      );

      callback({
        id: consumer.id,
        producerId: consumer.producerId,
        kind: consumer.kind,
        rtpParameters: consumer.rtpParameters,
      });
    } catch (error) {
      console.error("consume error:", error);
      callback({ error: error.message });
    }
  });

  // ── Resume Consumer ──────────────────────────────────────────────────

  socket.on("resumeConsumer", async (data, callback) => {
    try {
      const { callId, consumerId } = data;
      const call = activeCalls.get(callId);
      if (!call) return callback && callback({ error: "Call not found" });

      const peer = call.room.getPeer(userId);
      if (!peer) return callback && callback({ error: "Not in call" });

      const consumer = peer.consumers.find((c) => c.id === consumerId);
      if (consumer) {
        await consumer.resume();
        console.log(
          `▶️  Consumer ${consumerId} resumed for user ${userId} in call ${callId}`,
        );
      }

      callback && callback({ resumed: true });
    } catch (error) {
      console.error("resumeConsumer error:", error);
      callback && callback({ error: error.message });
    }
  });

  // ── Toggle Mute ──────────────────────────────────────────────────────

  socket.on("call:toggleMute", (data) => {
    const { callId, isMuted } = data;
    const call = activeCalls.get(callId);
    if (!call) return;

    const peer = call.room.getPeer(userId);
    if (peer && peer.producer) {
      if (isMuted) {
        peer.producer.pause();
      } else {
        peer.producer.resume();
      }
      console.log(
        `🔇 User ${userId} ${isMuted ? "muted" : "unmuted"} in call ${callId}`,
      );
    }

    // Notify other user
    const otherUserId =
      call.callerId === userId ? call.calleeId : call.callerId;
    const otherConn = onlineUsers.get(otherUserId);
    if (otherConn) {
      otherConn.socket.emit("call:peerMuteChanged", {
        callId,
        userId,
        isMuted,
      });
    }
  });

  // ── Disconnect ───────────────────────────────────────────────────────

  socket.on("disconnect", (reason) => {
    console.log(
      `👤 User ${userId || "unknown"} disconnected (socket: ${socket.id}, reason: ${reason})`,
    );

    // Clean up online users
    if (userId) {
      const current = onlineUsers.get(userId);
      if (current && current.socketId === socket.id) {
        onlineUsers.delete(userId);
      }

      // End any active/ringing calls for this user
      const userCalls = findAllCallsByUserId(userId);
      for (const { callId, call } of userCalls) {
        if (call.status === "ringing" || call.status === "active") {
          console.log(
            `📴 Auto-ending call ${callId} due to user ${userId} disconnect`,
          );

          const otherUserId =
            call.callerId === userId ? call.calleeId : call.callerId;
          const otherConn = onlineUsers.get(otherUserId);
          if (otherConn) {
            otherConn.socket.emit("call:ended", {
              callId,
              endedBy: userId,
              reason: "disconnect",
            });
          }

          call.room.close();
          activeCalls.delete(callId);
          console.log(
            `🗑️  Disconnected call ${callId} removed. Active calls: ${activeCalls.size}`,
          );
        }
      }
    }

    console.log(`Online users: ${onlineUsers.size}`);
  });
});

// ─── REST endpoints ──────────────────────────────────────────────────────────

app.get("/health", (req, res) => {
  res.json({
    status: "ok",
    announcedIp: ANNOUNCED_IP,
    onlineUsers: onlineUsers.size,
    activeCalls: activeCalls.size,
    mediasoupReady: !!router,
  });
});

app.get("/", (req, res) => res.send('voice server up'));

app.get("/online-users", (req, res) => {
  const users = [];
  for (const [uid] of onlineUsers) {
    users.push(uid);
  }
  res.json({ users });
});

app.get("/active-calls", (req, res) => {
  const calls = [];
  for (const [callId, call] of activeCalls) {
    calls.push({
      callId,
      callerId: call.callerId,
      calleeId: call.calleeId,
      status: call.status,
      createdAt: call.createdAt,
      age: Math.round((Date.now() - call.createdAt) / 1000) + "s",
      hasTransports: checkCallHasTransports(call),
    });
  }
  res.json({ calls, count: calls.length });
});

// ─── Start ───────────────────────────────────────────────────────────────────

const PORT = process.env.VOICE_SERVER_PORT || 3001;

(async () => {
  await initMediasoup();
  server.listen(PORT, "0.0.0.0", () => {
    console.log(`🚀 Voice server running on 0.0.0.0:${PORT}`);
    console.log(`📡 ANNOUNCED_IP: ${ANNOUNCED_IP}`);
    console.log(
      `🔊 RTC ports: ${mediasoupSettings.worker.rtcMinPort}-${mediasoupSettings.worker.rtcMaxPort}`,
    );
  });
})();
