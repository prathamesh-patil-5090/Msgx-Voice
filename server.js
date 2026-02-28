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

// callId -> { callerId, calleeId, callerName, calleeName, conversationId, status, room, createdAt, isGroup, participants }
const activeCalls = new Map();

// ─── Stale call cleanup interval (every 30 seconds) ─────────────────────────

const STALE_CALL_TIMEOUT_MS = 60000; // 60 seconds for stuck calls
const RINGING_TIMEOUT_MS = 5 * 60 * 1000; // 5 minutes — keep ringing even if user is offline
const OFFLINE_WAIT_MS = 5 * 60 * 1000; // 5 minutes — keep call alive after disconnect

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

    // Clean up "waiting" calls (kept alive after disconnect) past the offline wait window
    if (call.status === "waiting" && age > OFFLINE_WAIT_MS + 10000) {
      console.log(
        `🧹 Cleaning expired waiting call ${callId} (age: ${Math.round(age / 1000)}s)`,
      );
      cleanupCallById(callId, "offline_wait_expired");
      continue;
    }

    // Clean up active calls with no transports (media never connected)
    // Give extra time (5 min) in case a user disconnected and is reconnecting
    if (call.status === "active" && age > OFFLINE_WAIT_MS) {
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

  if (call.isGroup) {
    // Notify all participants in the group call
    for (const [uid, info] of (call.participants || new Map())) {
      const conn = onlineUsers.get(uid);
      if (conn) {
        conn.socket.emit("call:ended", {
          callId,
          endedBy: "server",
          reason: reason || "cleanup",
        });
      }
    }
  } else {
    // Notify both parties (1:1 call)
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

function getActiveParticipantCount(call) {
  if (!call.isGroup || !call.participants) return 0;
  let count = 0;
  for (const info of call.participants.values()) {
    if (info.status === "active") count++;
  }
  return count;
}

function getActiveParticipantList(call) {
  if (!call.isGroup || !call.participants) return [];
  const list = [];
  for (const [uid, info] of call.participants) {
    if (info.status === "active") {
      list.push({ userId: uid, name: info.name, status: info.status });
    }
  }
  return list;
}

/**
 * When a user comes online, deliver any pending calls they haven't answered yet.
 * This covers:
 *   1. 1:1 calls where the callee was offline when the call was initiated
 *   2. 1:1 calls where either party disconnected during ringing/active
 *   3. Group calls where the user was offline or disconnected
 */
function deliverPendingCallsToUser(userId, socket) {
  for (const [callId, call] of activeCalls.entries()) {
    const age = Date.now() - call.createdAt;
    if (age > RINGING_TIMEOUT_MS) continue; // too old, don't bother

    if (call.isGroup) {
      // Group call: check if this user is a participant with ringing/offline/disconnected status
      if (!call.participants.has(userId)) continue;
      const info = call.participants.get(userId);

      if (
        info.status === "ringing" ||
        info.status === "offline" ||
        info.status === "disconnected"
      ) {
        info.status = "ringing"; // reset to ringing
        console.log(
          `📲 Delivering pending group call ${callId} to user ${userId} (was ${info.status})`,
        );
        socket.emit("call:incoming", {
          callId,
          callerId: call.callerId,
          callerName: call.callerName,
          conversationId: call.conversationId,
          isGroup: true,
          isVideoCall: !!call.isVideoCall,
          groupName: call.groupName,
          participantCount: call.participants.size,
        });
      }
    } else {
      // 1:1 call
      if (call.calleeId === userId && call.status === "ringing") {
        // Callee just came online for a ringing call
        console.log(
          `📲 Delivering pending 1:1 call ${callId} to callee ${userId}`,
        );
        socket.emit("call:incoming", {
          callId,
          callerId: call.callerId,
          callerName: call.callerName,
          conversationId: call.conversationId,
          isVideoCall: !!call.isVideoCall,
        });
      } else if (
        (call.callerId === userId || call.calleeId === userId) &&
        call.status === "waiting"
      ) {
        // A user reconnected to a call that was kept alive after their disconnect
        call.status = "active";
        console.log(
          `📲 User ${userId} reconnected to waiting call ${callId} — resuming`,
        );
        // Notify the other party that this user is back
        const otherUserId =
          call.callerId === userId ? call.calleeId : call.callerId;
        const otherConn = onlineUsers.get(otherUserId);
        if (otherConn) {
          otherConn.socket.emit("call:peerReconnected", {
            callId,
            userId,
          });
        }
        // Tell the reconnected user to rejoin the call
        socket.emit("call:rejoin", {
          callId,
          status: "active",
          remoteUserId: otherUserId,
          isCaller: call.callerId === userId,
          conversationId: call.conversationId,
          isVideoCall: !!call.isVideoCall,
        });
      }
    }
  }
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
      {
        kind: "video",
        mimeType: "video/VP8",
        clockRate: 90000,
        parameters: {
          "x-google-start-bitrate": 1000,
        },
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
    initialAvailableOutgoingBitrate: 1500000,
  },
};

// ─── Per-peer state within a call ────────────────────────────────────────────

class PeerMedia {
  constructor(userId) {
    this.userId = userId;
    this.producerTransport = null;
    this.consumerTransport = null;
    this.producer = null; // audio producer
    this.videoProducer = null; // video producer
    this.consumers = [];
  }

  close() {
    try {
      if (this.producer) this.producer.close();
    } catch (e) {
      /* ignore */
    }
    this.producer = null;

    try {
      if (this.videoProducer) this.videoProducer.close();
    } catch (e) {
      /* ignore */
    }
    this.videoProducer = null;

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
    if (call.isGroup) {
      if (
        call.participants &&
        call.participants.has(userId) &&
        (call.status === "ringing" || call.status === "active")
      ) {
        return { callId, call };
      }
    } else {
      if (
        (call.callerId === userId || call.calleeId === userId) &&
        (call.status === "ringing" || call.status === "active")
      ) {
        return { callId, call };
      }
    }
  }
  return null;
}

function findAllCallsByUserId(userId) {
  const results = [];
  for (const [callId, call] of activeCalls.entries()) {
    if (call.isGroup) {
      if (call.participants && call.participants.has(userId)) {
        results.push({ callId, call });
      }
    } else {
      if (call.callerId === userId || call.calleeId === userId) {
        results.push({ callId, call });
      }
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
    console.log("No token provided, rejecting connection");
    return next(new Error("Authentication required"));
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

    // ── Deliver any pending/ringing calls to this user ───────────────
    deliverPendingCallsToUser(userId, socket);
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
    const { calleeId, callerName, conversationId, isVideoCall } = data;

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
      isVideoCall: !!isVideoCall,
      room: callRoom,
      createdAt: Date.now(),
    };

    activeCalls.set(callId, callData);

    console.log(
      `📞 ${isVideoCall ? "Video" : "Voice"} call initiated: ${callId} | ${callerId} -> ${calleeId} | Active calls: ${activeCalls.size}`,
    );

    // Notify callee (or keep call alive if offline)
    const calleeConnection = onlineUsers.get(calleeId);
    if (calleeConnection) {
      calleeConnection.socket.emit("call:incoming", {
        callId,
        callerId,
        callerName: callData.callerName,
        conversationId: callData.conversationId,
        isVideoCall: callData.isVideoCall,
      });
    } else {
      // Callee is offline — keep the call alive so they can join within 5 minutes
      console.log(
        `📞 Callee ${calleeId} is offline — keeping call ${callId} alive for up to 5 min`,
      );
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

    if (call.isGroup) {
      // Group call: mark this participant as declined
      if (!call.participants.has(userId)) {
        return callback && callback({ error: "Not part of this group call" });
      }

      const participantInfo = call.participants.get(userId);
      participantInfo.status = "declined";

      console.log(`❌ User ${userId} declined group call ${callId}`);

      // Notify caller that this person declined
      const callerConn = onlineUsers.get(call.callerId);
      if (callerConn) {
        callerConn.socket.emit("call:participantDeclined", {
          callId,
          userId,
        });
      }

      // Check if ALL callees have declined or are offline — if so, end the call
      let anyPending = false;
      for (const [uid, info] of call.participants) {
        if (uid !== call.callerId && (info.status === "ringing" || info.status === "active")) {
          anyPending = true;
          break;
        }
      }

      if (!anyPending) {
        // Everyone declined/offline — end the group call
        const callerEnd = onlineUsers.get(call.callerId);
        if (callerEnd) {
          callerEnd.socket.emit("call:ended", {
            callId,
            endedBy: "server",
            reason: "all_declined",
          });
        }
        call.room.close();
        activeCalls.delete(callId);
        console.log(
          `🗑️  Group call ${callId} ended (all declined). Active calls: ${activeCalls.size}`,
        );
      }

      return callback && callback({ status: "rejected" });
    }

    // 1:1 call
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

  // ── Initiate Group Call ──────────────────────────────────────────

  socket.on("call:initiateGroup", (data, callback) => {
    const callerId = userId;
    const { participantIds, callerName, conversationId, groupName, isVideoCall } = data;

    if (!callerId) {
      return callback && callback({ error: "Not authenticated" });
    }

    if (
      !participantIds ||
      !Array.isArray(participantIds) ||
      participantIds.length === 0
    ) {
      return callback && callback({ error: "No participants specified" });
    }

    // Filter out caller from participant list
    const calleeIds = participantIds.filter((id) => id !== callerId);
    if (calleeIds.length === 0) {
      return callback && callback({ error: "No other participants" });
    }

    // Check if caller is already in a call
    const existingCall = findCallByUserId(callerId);
    if (existingCall) {
      const age = Date.now() - existingCall.call.createdAt;
      const hasTransports = checkCallHasTransports(existingCall.call);
      if (age > 30000 && !hasTransports) {
        cleanupCallById(existingCall.callId, "auto_cleanup_before_group_call");
      } else {
        return callback && callback({ error: "You are already in a call" });
      }
    }

    // Check if there's already an active group call for this conversation
    if (conversationId) {
      for (const [existingCallId, existingCallData] of activeCalls.entries()) {
        if (
          existingCallData.isGroup &&
          existingCallData.conversationId === conversationId &&
          (existingCallData.status === "active" ||
            existingCallData.status === "ringing")
        ) {
          // There's already a group call for this conversation — tell caller to join that instead
          return (
            callback &&
            callback({
              error: "Group call already in progress",
              existingCallId,
            })
          );
        }
      }
    }

    const callId = generateCallId();
    const callRoom = new CallRoom(callId);

    // participants map: userId -> { status: 'ringing'|'active'|'declined', name }
    const participants = new Map();
    participants.set(callerId, {
      status: "active",
      name: callerName || `User ${callerId}`,
    });

    for (const cid of calleeIds) {
      participants.set(cid, { status: "ringing", name: `User ${cid}` });
    }

    const callData = {
      callerId,
      calleeId: null, // not used for group calls
      callerName: callerName || `User ${callerId}`,
      conversationId: conversationId || null,
      groupName: groupName || null,
      status: "ringing",
      isGroup: true,
      isVideoCall: !!isVideoCall,
      participants,
      room: callRoom,
      createdAt: Date.now(),
    };

    activeCalls.set(callId, callData);

    // Add caller to the room immediately
    callRoom.addPeer(callerId);

    console.log(
      `📞 Group call initiated: ${callId} | by ${callerId} | ${calleeIds.length} callees | Active calls: ${activeCalls.size}`,
    );

    // Notify all callees
    let atLeastOneOnline = false;
    for (const calleeId of calleeIds) {
      const calleeConn = onlineUsers.get(calleeId);
      if (calleeConn) {
        atLeastOneOnline = true;
        calleeConn.socket.emit("call:incoming", {
          callId,
          callerId,
          callerName: callData.callerName,
          conversationId: callData.conversationId,
          isGroup: true,
          isVideoCall: callData.isVideoCall,
          groupName: callData.groupName,
          participantCount: calleeIds.length + 1,
        });
      } else {
        participants.get(calleeId).status = "offline";
      }
    }

    if (!atLeastOneOnline) {
      // No one is online now, but keep the call alive — they may come online within 5 min
      console.log(
        `📞 No group callees online — keeping call ${callId} alive for up to 5 min`,
      );
    }

    // Set call to active immediately for the caller (they're already in)
    callData.status = "active";

    // Auto-timeout unanswered group call after 45 seconds
    setTimeout(() => {
      const call = activeCalls.get(callId);
      if (!call || !call.isGroup) return;

      // Check if anyone besides the caller has joined
      let anyoneJoined = false;
      for (const [uid, info] of call.participants) {
        if (uid !== call.callerId && info.status === "active") {
          anyoneJoined = true;
          break;
        }
      }

      if (!anyoneJoined) {
        console.log(`⏰ Group call ${callId} timed out (no one joined)`);

        for (const [uid] of call.participants) {
          const conn = onlineUsers.get(uid);
          if (conn) {
            conn.socket.emit("call:timeout", { callId });
          }
        }

        call.room.close();
        activeCalls.delete(callId);
        console.log(
          `🗑️  Timed out group call ${callId} removed. Active calls: ${activeCalls.size}`,
        );
      }
    }, RINGING_TIMEOUT_MS);

    callback &&
      callback({
        callId,
        status: "active",
        participants: Array.from(participants.entries()).map(
          ([uid, info]) => ({
            userId: uid,
            status: info.status,
            name: info.name,
          }),
        ),
      });
  });

  // ── Join Group Call (callee accepts a group call) ────────────────

  socket.on("call:joinGroup", (data, callback) => {
    const { callId } = data;
    const call = activeCalls.get(callId);

    if (!call || !call.isGroup) {
      return callback && callback({ error: "Group call not found" });
    }

    if (!call.participants.has(userId)) {
      return (
        callback &&
        callback({ error: "Not invited to this group call" })
      );
    }

    const participantInfo = call.participants.get(userId);
    if (participantInfo.status === "active") {
      return callback && callback({ error: "Already in this call" });
    }

    participantInfo.status = "active";
    call.room.addPeer(userId);

    console.log(
      `✅ User ${userId} joined group call ${callId}`,
    );

    // Notify all other active participants
    for (const [uid, info] of call.participants) {
      if (uid !== userId && info.status === "active") {
        const conn = onlineUsers.get(uid);
        if (conn) {
          conn.socket.emit("call:participantJoined", {
            callId,
            userId,
            userName: participantInfo.name,
            participantCount: getActiveParticipantCount(call),
          });
        }
      }
    }

    callback &&
      callback({
        status: "joined",
        participants: getActiveParticipantList(call),
      });
  });

  // ── Leave Group Call (without ending for others) ─────────────────

  socket.on("call:leaveGroup", (data, callback) => {
    const { callId } = data;
    const call = activeCalls.get(callId);

    if (!call || !call.isGroup) {
      return callback && callback({ error: "Group call not found" });
    }

    if (!call.participants.has(userId)) {
      return callback && callback({ status: "left" });
    }

    const participantInfo = call.participants.get(userId);
    participantInfo.status = "left";

    // Close peer media
    const peer = call.room.getPeer(userId);
    if (peer) {
      peer.close();
      call.room.peers.delete(userId);
    }

    console.log(`📴 User ${userId} left group call ${callId}`);

    // Notify remaining active participants
    for (const [uid, info] of call.participants) {
      if (uid !== userId && info.status === "active") {
        const conn = onlineUsers.get(uid);
        if (conn) {
          conn.socket.emit("call:participantLeft", {
            callId,
            userId,
            participantCount: getActiveParticipantCount(call),
          });
        }
      }
    }

    // If no active participants left, clean up the call
    const activeCount = getActiveParticipantCount(call);
    if (activeCount === 0) {
      console.log(
        `🗑️  Group call ${callId} has no active participants, cleaning up`,
      );
      call.room.close();
      activeCalls.delete(callId);
    } else if (activeCount === 1) {
      // Only one person left — notify them the call effectively ended
      for (const [uid, info] of call.participants) {
        if (info.status === "active") {
          const conn = onlineUsers.get(uid);
          if (conn) {
            conn.socket.emit("call:ended", {
              callId,
              endedBy: userId,
              reason: "last_participant",
            });
          }
        }
      }
      call.room.close();
      activeCalls.delete(callId);
      console.log(
        `🗑️  Group call ${callId} ended (only 1 participant left). Active calls: ${activeCalls.size}`,
      );
    }

    callback && callback({ status: "left" });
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

    if (call.isGroup) {
      // For group calls, "end" from the caller kills the whole call
      // Other participants should use "call:leaveGroup"
      if (call.callerId === userId) {
        console.log(`📴 Group call ${callId} ended by initiator ${userId}`);

        for (const [uid, info] of call.participants) {
          if (uid !== userId && info.status === "active") {
            const conn = onlineUsers.get(uid);
            if (conn) {
              conn.socket.emit("call:ended", {
                callId,
                endedBy: userId,
                reason: "initiator_ended",
              });
            }
          }
        }

        call.room.close();
        activeCalls.delete(callId);
        console.log(
          `🗑️  Group call ${callId} ended. Active calls: ${activeCalls.size}`,
        );
      } else {
        // Non-initiator: treat as leave
        const participantInfo = call.participants.get(userId);
        if (participantInfo) {
          participantInfo.status = "left";

          const peer = call.room.getPeer(userId);
          if (peer) {
            peer.close();
            call.room.peers.delete(userId);
          }

          for (const [uid, info] of call.participants) {
            if (uid !== userId && info.status === "active") {
              const conn = onlineUsers.get(uid);
              if (conn) {
                conn.socket.emit("call:participantLeft", {
                  callId,
                  userId,
                  participantCount: getActiveParticipantCount(call),
                });
              }
            }
          }

          const activeCount = getActiveParticipantCount(call);
          if (activeCount <= 1) {
            for (const [uid, info] of call.participants) {
              if (info.status === "active") {
                const conn = onlineUsers.get(uid);
                if (conn) {
                  conn.socket.emit("call:ended", {
                    callId,
                    endedBy: userId,
                    reason: "last_participant",
                  });
                }
              }
            }
            call.room.close();
            activeCalls.delete(callId);
            console.log(
              `🗑️  Group call ${callId} ended (last participant left). Active calls: ${activeCalls.size}`,
            );
          }
        }
      }

      return callback && callback({ status: "ended" });
    }

    // 1:1 call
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

  // ── Produce (send audio or video) ──────────────────────────────────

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

      const isVideo = kind === "video";

      // Close existing producer of same kind if any (prevents stale producers)
      if (isVideo) {
        if (peer.videoProducer) {
          try {
            peer.videoProducer.close();
          } catch (e) {
            /* ignore */
          }
          peer.videoProducer = null;
        }
      } else {
        if (peer.producer) {
          try {
            peer.producer.close();
          } catch (e) {
            /* ignore */
          }
          peer.producer = null;
        }
      }

      const producer = await peer.producerTransport.produce({
        kind,
        rtpParameters,
      });

      if (isVideo) {
        peer.videoProducer = producer;
      } else {
        peer.producer = producer;
      }

      producer.on("transportclose", () => {
        console.log(
          `${isVideo ? "📹" : "🎤"} Producer transport closed for user ${userId} in call ${callId}`,
        );
        producer.close();
        if (isVideo) {
          peer.videoProducer = null;
        } else {
          peer.producer = null;
        }
      });

      console.log(
        `${isVideo ? "📹" : "🎤"} User ${userId} producing ${kind} in call ${callId} (producer: ${producer.id})`,
      );

      // Notify other peer(s) so they can consume
      if (call.isGroup) {
        // Group call: notify ALL other active participants
        for (const [uid, info] of call.participants) {
          if (uid !== userId && info.status === "active") {
            const conn = onlineUsers.get(uid);
            if (conn) {
              conn.socket.emit("call:newProducer", {
                callId,
                producerId: producer.id,
                producerUserId: userId,
                kind,
              });
            }
          }
        }
      } else {
        // 1:1 call: notify the other user
        const otherUserId =
          call.callerId === userId ? call.calleeId : call.callerId;
        const otherConn = onlineUsers.get(otherUserId);
        if (otherConn) {
          otherConn.socket.emit("call:newProducer", {
            callId,
            producerId: producer.id,
            producerUserId: userId,
            kind,
          });
        }
      }

      callback({ id: producer.id });
    } catch (error) {
      console.error("produce error:", error);
      callback({ error: error.message });
    }
  });

  // ── Get existing producers (for race-condition recovery) ─────────────

  socket.on("getExistingProducers", (data, callback) => {
    try {
      const { callId } = data;
      const call = activeCalls.get(callId);

      if (!call) {
        return callback({ error: "Call not found" });
      }

      const producers = [];

      // Iterate over CallRoom peers (works for both 1:1 and group calls)
      if (call.room && call.room.peers) {
        for (const [uid, peer] of call.room.peers) {
          if (uid === userId) continue; // skip self

          if (peer.producer && !peer.producer.closed) {
            producers.push({
              producerId: peer.producer.id,
              producerUserId: uid,
              kind: peer.producer.kind || "audio",
            });
          }
          if (peer.videoProducer && !peer.videoProducer.closed) {
            producers.push({
              producerId: peer.videoProducer.id,
              producerUserId: uid,
              kind: "video",
            });
          }
        }
      }

      console.log(
        `📋 User ${userId} requested existing producers for call ${callId}: ${producers.length} found`,
      );
      callback({ producers });
    } catch (error) {
      console.error("getExistingProducers error:", error);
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

    if (call.isGroup) {
      // Notify all other active participants
      for (const [uid, info] of call.participants) {
        if (uid !== userId && info.status === "active") {
          const conn = onlineUsers.get(uid);
          if (conn) {
            conn.socket.emit("call:peerMuteChanged", {
              callId,
              userId,
              isMuted,
            });
          }
        }
      }
    } else {
      // Notify other user (1:1)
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
    }
  });

  // ── Upgrade to Video (1:1 only) ─────────────────────────────────────

  socket.on("call:upgradeToVideo", (data, callback) => {
    const { callId } = data;
    const call = activeCalls.get(callId);

    if (!call) return callback && callback({ error: "Call not found" });
    if (call.isGroup) return callback && callback({ error: "Cannot upgrade group calls to video" });
    if (call.status !== "active") return callback && callback({ error: "Call not active" });

    call.isVideoCall = true;
    console.log(`📹 Call ${callId} upgraded to video by user ${userId}`);

    // Notify other user
    const otherUserId = call.callerId === userId ? call.calleeId : call.callerId;
    const otherConn = onlineUsers.get(otherUserId);
    if (otherConn) {
      otherConn.socket.emit("call:upgradedToVideo", { callId, byUserId: userId });
    }

    callback && callback({ status: "ok" });
  });

  // ── Toggle Camera (pause/resume video producer) ─────────────────────

  socket.on("call:toggleCamera", (data) => {
    const { callId, isCameraOn } = data;
    const call = activeCalls.get(callId);
    if (!call) return;

    const peer = call.room.getPeer(userId);
    if (peer && peer.videoProducer) {
      if (!isCameraOn) {
        peer.videoProducer.pause();
      } else {
        peer.videoProducer.resume();
      }
      console.log(
        `📹 User ${userId} camera ${isCameraOn ? "on" : "off"} in call ${callId}`,
      );
    }

    // Notify the other side(s)
    if (call.isGroup) {
      for (const [uid, info] of call.participants) {
        if (uid !== userId && info.status === "active") {
          const conn = onlineUsers.get(uid);
          if (conn) {
            conn.socket.emit("call:peerCameraChanged", { callId, userId, isCameraOn });
          }
        }
      }
    } else {
      const otherUserId = call.callerId === userId ? call.calleeId : call.callerId;
      const otherConn = onlineUsers.get(otherUserId);
      if (otherConn) {
        otherConn.socket.emit("call:peerCameraChanged", { callId, userId, isCameraOn });
      }
    }
  });

  // ── Close Video Producer (turn off camera completely) ───────────────

  socket.on("call:closeVideoProducer", (data) => {
    const { callId } = data;
    const call = activeCalls.get(callId);
    if (!call) return;

    const peer = call.room.getPeer(userId);
    if (peer && peer.videoProducer) {
      try {
        peer.videoProducer.close();
      } catch (e) { /* ignore */ }
      peer.videoProducer = null;
      console.log(`📹 User ${userId} closed video producer in call ${callId}`);
    }

    // Notify the other side(s) that camera is off
    if (call.isGroup) {
      for (const [uid, info] of call.participants) {
        if (uid !== userId && info.status === "active") {
          const conn = onlineUsers.get(uid);
          if (conn) {
            conn.socket.emit("call:peerCameraChanged", { callId, userId, isCameraOn: false });
          }
        }
      }
    } else {
      const otherUserId = call.callerId === userId ? call.calleeId : call.callerId;
      const otherConn = onlineUsers.get(otherUserId);
      if (otherConn) {
        otherConn.socket.emit("call:peerCameraChanged", { callId, userId, isCameraOn: false });
      }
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

      // Handle calls for this user — keep them alive for up to 5 min
      const userCalls = findAllCallsByUserId(userId);
      for (const { callId, call } of userCalls) {
        if (call.status === "ringing" || call.status === "active" || call.status === "waiting") {
          console.log(
            `📴 User ${userId} disconnected from call ${callId} (status: ${call.status}) — keeping alive for reconnection`,
          );

          if (call.isGroup) {
            // Mark the user as disconnected in the group call
            const participantInfo = call.participants.get(userId);
            if (participantInfo) {
              participantInfo.status = "disconnected";
            }

            // Close their peer media (but keep the room alive)
            const peer = call.room.getPeer(userId);
            if (peer) {
              peer.close();
              call.room.peers.delete(userId);
            }

            // Notify remaining active participants
            for (const [uid, info] of call.participants) {
              if (uid !== userId && info.status === "active") {
                const conn = onlineUsers.get(uid);
                if (conn) {
                  conn.socket.emit("call:participantLeft", {
                    callId,
                    userId,
                    participantCount: getActiveParticipantCount(call),
                    reason: "disconnect",
                  });
                }
              }
            }

            // If NO active participants left, keep call alive for 5 min (instead of deleting)
            const activeCount = getActiveParticipantCount(call);
            if (activeCount === 0) {
              console.log(
                `⏳ Group call ${callId}: no active participants — waiting up to 5 min for reconnection`,
              );
              // Stale cleanup interval will handle the timeout
            } else if (activeCount === 1) {
              // Only 1 person left — notify them the others disconnected but call is still alive
              for (const [uid, info] of call.participants) {
                if (info.status === "active") {
                  const conn = onlineUsers.get(uid);
                  if (conn) {
                    conn.socket.emit("call:waitingForPeers", {
                      callId,
                      message: "Other participants disconnected. Waiting for them to reconnect...",
                      timeoutMs: OFFLINE_WAIT_MS,
                    });
                  }
                }
              }
            }
          } else {
            // 1:1 call — keep alive for 5 min so the other user can reconnect
            const wasActive = call.status === "active";
            call.status = "waiting";

            // Close this user's peer media but keep room alive
            const peer = call.room.getPeer(userId);
            if (peer) {
              peer.close();
              call.room.peers.delete(userId);
            }

            const otherUserId =
              call.callerId === userId ? call.calleeId : call.callerId;
            const otherConn = onlineUsers.get(otherUserId);

            if (wasActive && otherConn) {
              // Notify the other user that their peer disconnected but the call is kept alive
              otherConn.socket.emit("call:peerDisconnected", {
                callId,
                userId,
                timeoutMs: OFFLINE_WAIT_MS,
              });
            }

            console.log(
              `⏳ 1:1 call ${callId} set to 'waiting' — alive for up to 5 min`,
            );

            // Set a 5-minute timeout to clean up if no one reconnects
            setTimeout(() => {
              const c = activeCalls.get(callId);
              if (c && c.status === "waiting") {
                console.log(
                  `⏰ Waiting call ${callId} expired after 5 min — cleaning up`,
                );
                cleanupCallById(callId, "offline_wait_expired");
              }
            }, OFFLINE_WAIT_MS);
          }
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
      isGroup: !!call.isGroup,
      participantCount: call.isGroup ? getActiveParticipantCount(call) : 2,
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
