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



function getLocalLanIp() {
  const interfaces = os.networkInterfaces();
  for (const name of Object.keys(interfaces)) {
    for (const iface of interfaces[name]) {

      if (iface.family === "IPv4" && !iface.internal) {
        return iface.address;
      }
    }
  }
  return "127.0.0.1";
}

const ANNOUNCED_IP = process.env.ANNOUNCED_IP || getLocalLanIp();
console.log(`📡 Using ANNOUNCED_IP: ${ANNOUNCED_IP}`);



let worker;
let router;


const onlineUsers = new Map();


const activeCalls = new Map();



const STALE_CALL_TIMEOUT_MS = 60000;
const RINGING_TIMEOUT_MS = 5 * 60 * 1000;
const OFFLINE_WAIT_MS = 5 * 60 * 1000;

setInterval(() => {
  const now = Date.now();
  for (const [callId, call] of activeCalls.entries()) {
    const age = now - call.createdAt;


    if (call.status === "ringing" && age > RINGING_TIMEOUT_MS + 5000) {
      console.log(
        `🧹 Cleaning stale ringing call ${callId} (age: ${Math.round(age / 1000)}s)`,
      );
      cleanupCallById(callId, "stale_ringing");
      continue;
    }


    if (call.status === "waiting" && age > OFFLINE_WAIT_MS + 10000) {
      console.log(
        `🧹 Cleaning expired waiting call ${callId} (age: ${Math.round(age / 1000)}s)`,
      );
      cleanupCallById(callId, "offline_wait_expired");
      continue;
    }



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
    if (age > RINGING_TIMEOUT_MS) continue;

    if (call.isGroup) {

      if (!call.participants.has(userId)) continue;
      const info = call.participants.get(userId);

      if (
        info.status === "ringing" ||
        info.status === "offline" ||
        info.status === "disconnected"
      ) {
        info.status = "ringing";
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

      if (call.calleeId === userId && call.status === "ringing") {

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

        call.status = "active";
        console.log(
          `📲 User ${userId} reconnected to waiting call ${callId} — resuming`,
        );

        const otherUserId =
          call.callerId === userId ? call.calleeId : call.callerId;
        const otherConn = onlineUsers.get(otherUserId);
        if (otherConn) {
          otherConn.socket.emit("call:peerReconnected", {
            callId,
            userId,
          });
        }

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



class PeerMedia {
  constructor(userId) {
    this.userId = userId;
    this.producerTransport = null;
    this.consumerTransport = null;
    this.producer = null;
    this.videoProducer = null;
    this.consumers = [];
  }

  close() {
    try {
      if (this.producer) this.producer.close();
    } catch (e) {

    }
    this.producer = null;

    try {
      if (this.videoProducer) this.videoProducer.close();
    } catch (e) {

    }
    this.videoProducer = null;

    for (const c of this.consumers) {
      try {
        c.close();
      } catch (e) {

      }
    }
    this.consumers = [];

    try {
      if (this.producerTransport) this.producerTransport.close();
    } catch (e) {

    }
    this.producerTransport = null;

    try {
      if (this.consumerTransport) this.consumerTransport.close();
    } catch (e) {

    }
    this.consumerTransport = null;
  }
}

class CallRoom {
  constructor(callId) {
    this.callId = callId;
    this.peers = new Map();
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



io.use((socket, next) => {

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

    const existing = onlineUsers.get(userId);
    if (existing && existing.socketId !== socket.id) {

      console.log(
        `👤 User ${userId} reconnecting — disconnecting old socket ${existing.socketId}`,
      );
      try {
        existing.socket.disconnect(true);
      } catch (e) {

      }
    }
    onlineUsers.set(userId, { socketId: socket.id, socket });
    console.log(
      `👤 User ${userId} connected (socket: ${socket.id}). Online: ${onlineUsers.size}`,
    );


    deliverPendingCallsToUser(userId, socket);
  }



  socket.on("ping", (callback) => {
    if (typeof callback === "function") callback({ pong: true });
  });



  socket.on("getRouterRtpCapabilities", (data, callback) => {

    if (typeof data === "function") {
      callback = data;
    }
    if (!router) {
      return callback({ error: "Router not ready" });
    }
    callback({ rtpCapabilities: router.rtpCapabilities });
  });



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



  socket.on("call:initiate", (data, callback) => {
    const callerId = userId;
    const { calleeId, callerName, conversationId, isVideoCall } = data;

    if (!callerId) {
      return callback && callback({ error: "Not authenticated" });
    }

    if (!calleeId || callerId === calleeId) {
      return callback && callback({ error: "Invalid callee" });
    }


    const existingCall = findCallByUserId(callerId);
    if (existingCall) {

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

      console.log(
        `📞 Callee ${calleeId} is offline — keeping call ${callId} alive for up to 5 min`,
      );
    }


    setTimeout(() => {
      const call = activeCalls.get(callId);
      if (call && call.status === "ringing") {
        console.log(`⏰ Call ${callId} timed out (no answer)`);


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


    call.room.addPeer(call.callerId);
    call.room.addPeer(call.calleeId);


    const callerConn = onlineUsers.get(call.callerId);
    if (callerConn) {
      callerConn.socket.emit("call:accepted", { callId });
    }

    callback && callback({ status: "accepted" });
  });



  socket.on("call:reject", (data, callback) => {
    const { callId } = data;
    const call = activeCalls.get(callId);

    if (!call) {
      return callback && callback({ error: "Call not found" });
    }

    if (call.isGroup) {

      if (!call.participants.has(userId)) {
        return callback && callback({ error: "Not part of this group call" });
      }

      const participantInfo = call.participants.get(userId);
      participantInfo.status = "declined";

      console.log(`❌ User ${userId} declined group call ${callId}`);


      const callerConn = onlineUsers.get(call.callerId);
      if (callerConn) {
        callerConn.socket.emit("call:participantDeclined", {
          callId,
          userId,
        });
      }


      let anyPending = false;
      for (const [uid, info] of call.participants) {
        if (uid !== call.callerId && (info.status === "ringing" || info.status === "active")) {
          anyPending = true;
          break;
        }
      }

      if (!anyPending) {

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


    if (call.calleeId !== userId) {
      return (
        callback && callback({ error: "Not authorized to reject this call" })
      );
    }

    console.log(`❌ Call ${callId} rejected by user ${userId}`);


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


    const calleeIds = participantIds.filter((id) => id !== callerId);
    if (calleeIds.length === 0) {
      return callback && callback({ error: "No other participants" });
    }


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


    if (conversationId) {
      for (const [existingCallId, existingCallData] of activeCalls.entries()) {
        if (
          existingCallData.isGroup &&
          existingCallData.conversationId === conversationId &&
          (existingCallData.status === "active" ||
            existingCallData.status === "ringing")
        ) {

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
      calleeId: null,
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


    callRoom.addPeer(callerId);

    console.log(
      `📞 Group call initiated: ${callId} | by ${callerId} | ${calleeIds.length} callees | Active calls: ${activeCalls.size}`,
    );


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

      console.log(
        `📞 No group callees online — keeping call ${callId} alive for up to 5 min`,
      );
    }


    callData.status = "active";


    setTimeout(() => {
      const call = activeCalls.get(callId);
      if (!call || !call.isGroup) return;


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


    const peer = call.room.getPeer(userId);
    if (peer) {
      peer.close();
      call.room.peers.delete(userId);
    }

    console.log(`📴 User ${userId} left group call ${callId}`);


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
    if (activeCount === 0) {
      console.log(
        `🗑️  Group call ${callId} has no active participants, cleaning up`,
      );
      call.room.close();
      activeCalls.delete(callId);
    } else if (activeCount === 1) {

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



  socket.on("call:end", (data, callback) => {
    const { callId } = data;
    const call = activeCalls.get(callId);

    if (!call) {

      console.log(`📴 call:end for ${callId} — already removed (this is OK)`);
      return callback && callback({ status: "ended" });
    }

    if (call.isGroup) {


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


    if (call.callerId !== userId && call.calleeId !== userId) {
      return callback && callback({ error: "Not part of this call" });
    }

    console.log(`📴 Call ${callId} ended by user ${userId}`);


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



  socket.on("createTransport", async (data, callback) => {
    try {
      const { callId, direction } = data;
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

        if (peer.producerTransport) {
          try {
            peer.producerTransport.close();
          } catch (e) {

          }
        }
        peer.producerTransport = transport;
      } else {

        if (peer.consumerTransport) {
          try {
            peer.consumerTransport.close();
          } catch (e) {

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


      if (isVideo) {
        if (peer.videoProducer) {
          try {
            peer.videoProducer.close();
          } catch (e) {

          }
          peer.videoProducer = null;
        }
      } else {
        if (peer.producer) {
          try {
            peer.producer.close();
          } catch (e) {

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


      if (call.isGroup) {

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



  socket.on("getExistingProducers", (data, callback) => {
    try {
      const { callId } = data;
      const call = activeCalls.get(callId);

      if (!call) {
        return callback({ error: "Call not found" });
      }

      const producers = [];


      if (call.room && call.room.peers) {
        for (const [uid, peer] of call.room.peers) {
          if (uid === userId) continue;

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



  socket.on("call:upgradeToVideo", (data, callback) => {
    const { callId } = data;
    const call = activeCalls.get(callId);

    if (!call) return callback && callback({ error: "Call not found" });
    if (call.isGroup) return callback && callback({ error: "Cannot upgrade group calls to video" });
    if (call.status !== "active") return callback && callback({ error: "Call not active" });

    call.isVideoCall = true;
    console.log(`📹 Call ${callId} upgraded to video by user ${userId}`);


    const otherUserId = call.callerId === userId ? call.calleeId : call.callerId;
    const otherConn = onlineUsers.get(otherUserId);
    if (otherConn) {
      otherConn.socket.emit("call:upgradedToVideo", { callId, byUserId: userId });
    }

    callback && callback({ status: "ok" });
  });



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



  socket.on("call:closeVideoProducer", (data) => {
    const { callId } = data;
    const call = activeCalls.get(callId);
    if (!call) return;

    const peer = call.room.getPeer(userId);
    if (peer && peer.videoProducer) {
      try {
        peer.videoProducer.close();
      } catch (e) { }
      peer.videoProducer = null;
      console.log(`📹 User ${userId} closed video producer in call ${callId}`);
    }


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



  socket.on("disconnect", (reason) => {
    console.log(
      `👤 User ${userId || "unknown"} disconnected (socket: ${socket.id}, reason: ${reason})`,
    );


    if (userId) {
      const current = onlineUsers.get(userId);
      if (current && current.socketId === socket.id) {
        onlineUsers.delete(userId);
      }


      const userCalls = findAllCallsByUserId(userId);
      for (const { callId, call } of userCalls) {
        if (call.status === "ringing" || call.status === "active" || call.status === "waiting") {
          console.log(
            `📴 User ${userId} disconnected from call ${callId} (status: ${call.status}) — keeping alive for reconnection`,
          );

          if (call.isGroup) {

            const participantInfo = call.participants.get(userId);
            if (participantInfo) {
              participantInfo.status = "disconnected";
            }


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
                    reason: "disconnect",
                  });
                }
              }
            }


            const activeCount = getActiveParticipantCount(call);
            if (activeCount === 0) {
              console.log(
                `⏳ Group call ${callId}: no active participants — waiting up to 5 min for reconnection`,
              );

            } else if (activeCount === 1) {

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

            const wasActive = call.status === "active";
            call.status = "waiting";


            const peer = call.room.getPeer(userId);
            if (peer) {
              peer.close();
              call.room.peers.delete(userId);
            }

            const otherUserId =
              call.callerId === userId ? call.calleeId : call.callerId;
            const otherConn = onlineUsers.get(otherUserId);

            if (wasActive && otherConn) {

              otherConn.socket.emit("call:peerDisconnected", {
                callId,
                userId,
                timeoutMs: OFFLINE_WAIT_MS,
              });
            }

            console.log(
              `⏳ 1:1 call ${callId} set to 'waiting' — alive for up to 5 min`,
            );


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
