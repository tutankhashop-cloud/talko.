const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const { AccessToken } = require("livekit-server-sdk");
const { randomUUID } = require("crypto");

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: process.env.FRONTEND_ORIGIN || "*",
    methods: ["GET", "POST"]
  }
});

app.use(express.json());
app.use(express.static("public"));

const PORT = process.env.PORT || 3000;
const queue = [];
const blocked = new Map();

app.get("/health", (req, res) => {
  res.json({ status: "TALKO online" });
});

function isBlocked(a, b) {
  return blocked.get(a)?.has(b) || blocked.get(b)?.has(a);
}

function removeFromQueue(socket) {
  const index = queue.indexOf(socket);
  if (index !== -1) queue.splice(index, 1);
}

function compatible(a, b) {
  const aFilter = a.data.countryFilter;
  const bFilter = b.data.countryFilter;

  const aAccepts = aFilter === "ANY" || aFilter === b.data.country;
  const bAccepts = bFilter === "ANY" || bFilter === a.data.country;

  return aAccepts && bAccepts && !isBlocked(a.id, b.id);
}

async function giveVideoAccess(socket, roomName) {
  const token = new AccessToken(
    process.env.LIVEKIT_API_KEY,
    process.env.LIVEKIT_API_SECRET,
    {
      identity: socket.id,
      ttl: "1h"
    }
  );

  token.addGrant({
    roomJoin: true,
    room: roomName,
    canPublish: true,
    canSubscribe: true
  });

  socket.emit("video-access", {
    serverUrl: process.env.LIVEKIT_URL,
    token: await token.toJwt()
  });
}

async function matchUsers(a, b) {
  const roomName = "talko-" + randomUUID();

  a.data.partnerId = b.id;
  b.data.partnerId = a.id;
  a.data.roomName = roomName;
  b.data.roomName = roomName;

  await Promise.all([
    a.join(roomName),
    b.join(roomName)
  ]);

  a.emit("matched", {
    partnerId: b.id,
    country: b.data.country
  });

  b.emit("matched", {
    partnerId: a.id,
    country: a.data.country
  });

  await Promise.all([
    giveVideoAccess(a, roomName),
    giveVideoAccess(b, roomName)
  ]);
}

function findMatch(socket) {
  for (let i = 0; i < queue.length; i++) {
    const candidate = queue[i];

    if (
      candidate.connected &&
      candidate.id !== socket.id &&
      compatible(socket, candidate)
    ) {
      queue.splice(i, 1);
      matchUsers(socket, candidate).catch(console.error);
      return;
    }
  }

  if (!queue.includes(socket)) queue.push(socket);
  socket.emit("waiting");
}

function leaveCurrent(socket) {
  removeFromQueue(socket);

  const partnerId = socket.data.partnerId;
  const roomName = socket.data.roomName;

  if (roomName) socket.leave(roomName);

  socket.data.partnerId = null;
  socket.data.roomName = null;

  if (partnerId) {
    const partner = io.sockets.sockets.get(partnerId);

    if (partner) {
      partner.leave(roomName);
      partner.data.partnerId = null;
      partner.data.roomName = null;
      partner.emit("partner-left");
    }
  }
}

io.on("connection", (socket) => {
  socket.on("start", (settings) => {
    if (!settings || settings.ageConfirmed !== true) {
      socket.emit("error-message", "Devi confermare di avere almeno 18 anni.");
      return;
    }

    const country = String(settings.country || "IT").slice(0, 2).toUpperCase();
    const countryFilter = String(settings.countryFilter || "ANY")
      .slice(0, 3)
      .toUpperCase();

    socket.data.country = country;
    socket.data.countryFilter = countryFilter;

    leaveCurrent(socket);
    findMatch(socket);
  });

  socket.on("next", () => {
    leaveCurrent(socket);
    findMatch(socket);
  });

  socket.on("chat-message", (message) => {
    const partnerId = socket.data.partnerId;
    if (!partnerId || typeof message !== "string") return;

    const cleanMessage = message.trim().slice(0, 500);
    if (!cleanMessage) return;

    io.to(partnerId).emit("chat-message", {
      sender: "partner",
      message: cleanMessage
    });

    socket.emit("chat-message", {
      sender: "you",
      message: cleanMessage
    });
  });

  socket.on("block-user", () => {
    const partnerId = socket.data.partnerId;
    if (!partnerId) return;

    if (!blocked.has(socket.id)) blocked.set(socket.id, new Set());
    blocked.get(socket.id).add(partnerId);

    leaveCurrent(socket);
    socket.emit("user-blocked");
  });

  socket.on("report-user", (reason) => {
    const partnerId = socket.data.partnerId;
    if (!partnerId) return;

    console.log("TALKO report:", {
      reporter: socket.id,
      reported: partnerId,
      reason: String(reason || "Other").slice(0, 100),
      date: new Date().toISOString()
    });

    socket.emit("report-received");
    leaveCurrent(socket);
  });

  socket.on("disconnect", () => {
    leaveCurrent(socket);
  });
});

server.listen(PORT, () => {
  console.log(`TALKO server running on port ${PORT}`);
});
