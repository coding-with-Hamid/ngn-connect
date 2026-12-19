const express = require("express");
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const bcrypt = require("bcryptjs");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
// maxHttpBufferSize is raised so voice messages (binary audio) can pass through
const io = new Server(server, { maxHttpBufferSize: 2e6 });

app.use(express.static("public"));

// ---------- Database (JSON file; on Railway it lives on the volume) ----------
const DB_FILE = process.env.DB_FILE || "data.json";
const DATA_DIR = path.dirname(path.resolve(DB_FILE));
const VOICE_DIR = path.join(DATA_DIR, "voice");
fs.mkdirSync(VOICE_DIR, { recursive: true });

let db = {};
if (fs.existsSync(DB_FILE)) {
  try { db = JSON.parse(fs.readFileSync(DB_FILE, "utf8")); } catch (e) { console.error(e); }
}
db.users = db.users || {};
db.sessions = db.sessions || {};
db.messages = db.messages || [];
console.log("Database file:", path.resolve(DB_FILE), "| users:", Object.keys(db.users).length, "| messages:", db.messages.length);

function save() {
  fs.writeFileSync(DB_FILE, JSON.stringify(db, null, 2));
}

const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
function findByEmail(email) {
  return Object.values(db.users).find((u) => u.email === email);
}
function publicInfo(u) {
  return { id: u.id, name: u.name, about: u.about || "" };
}
function genNumber() {
  let n;
  do {
    n = String(Math.floor(1000000000 + Math.random() * 9000000000)); // 10 digits
  } while (db.users[n]);
  return n;
}
function extFor(mime) {
  if (/mp4/.test(mime)) return "mp4";
  if (/ogg/.test(mime)) return "ogg";
  return "webm";
}

// ---------- Online tracking ----------
const online = {};        // userId -> socket.id
const socketUser = {};    // socket.id -> userId
const socketToken = {};   // socket.id -> session token (used in voice file URLs)

function tokenOf(uid) {
  return socketToken[online[uid]];
}

// ---------- Messages ----------
function clientMsg(m, viewer, token) {
  const o = {
    id: m.id,
    with: m.from === viewer ? m.to : m.from,
    mine: m.from === viewer,
    type: m.type,
    ts: m.ts,
  };
  if (m.type === "text") o.text = m.text;
  if (m.type === "voice") {
    o.url = "/voice/" + m.file + "?t=" + token;
    o.mime = m.mime;
    o.duration = m.duration;
  }
  if (m.type === "call") o.video = !!m.video;
  return o;
}

function historyFor(uid, token) {
  return db.messages
    .filter((m) => m.from === uid || m.to === uid)
    .slice(-1000)
    .map((m) => clientMsg(m, uid, token));
}

function unreadFor(uid, cid) {
  const lastRead = (db.users[uid].lastRead || {})[cid] || 0;
  let n = 0;
  for (const m of db.messages) {
    if (m.to === uid && m.from === cid && m.ts > lastRead) n++;
  }
  return n;
}

// store a message; deliver it right away if the receiver is online
function addMessage(m) {
  m.id = crypto.randomBytes(6).toString("hex");
  m.ts = Date.now();
  db.messages.push(m);
  save();
  if (online[m.to]) {
    io.to(online[m.to]).emit("message", clientMsg(m, m.to, tokenOf(m.to)));
  }
  return m;
}

// voice files are only served to the two people in that conversation
app.get("/voice/:file", (req, res) => {
  const file = req.params.file;
  if (!/^[a-f0-9]{32}\.[a-z0-9]{2,5}$/.test(file)) return res.sendStatus(404);
  const uid = db.sessions[req.query.t];
  if (!uid) return res.sendStatus(403);
  const m = db.messages.find((x) => x.file === file);
  if (!m || (m.from !== uid && m.to !== uid)) return res.sendStatus(403);
  res.type(m.mime);
  res.sendFile(path.join(VOICE_DIR, file));
});

// ---------- State pushed to clients ----------
function stateFor(uid) {
  const u = db.users[uid];
  return {
    me: { id: u.id, name: u.name, email: u.email, about: u.about || "", created: u.created },
    contacts: u.contacts.map((c) => ({
      ...publicInfo(db.users[c]),
      online: !!online[c],
      unread: unreadFor(uid, c),
    })),
    incoming: u.incoming.map((c) => publicInfo(db.users[c])),
  };
}

function pushState(uid) {
  const s = online[uid];
  if (s) io.to(s).emit("state", stateFor(uid));
}

function pushToContacts(uid) {
  db.users[uid].contacts.forEach(pushState);
}

function attach(socket, uid, token) {
  const old = online[uid];
  if (old && old !== socket.id) {
    io.to(old).emit("kicked");          // the same account was opened somewhere else
    delete socketUser[old];
    delete socketToken[old];
  }
  online[uid] = socket.id;
  socketUser[socket.id] = uid;
  socketToken[socket.id] = token;
  pushState(uid);
  socket.emit("history", historyFor(uid, token));
  pushToContacts(uid);
}

function newSession(uid) {
  const token = crypto.randomBytes(16).toString("hex");
  db.sessions[token] = uid;
  save();
  return token;
}

function acceptFrom(me, id) {
  const u = db.users[me];
  const o = db.users[id];
  u.incoming = u.incoming.filter((x) => x !== id);
  o.incoming = o.incoming.filter((x) => x !== me);
  if (!u.contacts.includes(id)) u.contacts.push(id);
  if (!o.contacts.includes(me)) o.contacts.push(me);
  save();
  pushState(me);
  pushState(id);
}

// can this socket reach "to" right now? (must be a contact and online)
function canReach(socket, to) {
  const from = socketUser[socket.id];
  if (!from) return null;
  const u = db.users[from];
  if (!u || !u.contacts.includes(to) || !online[to]) return null;
  return from;
}

// is "to" one of my contacts? (works even if they are offline)
function contactOf(socket, to) {
  const from = socketUser[socket.id];
  if (!from) return null;
  const u = db.users[from];
  if (!u || !u.contacts.includes(to)) return null;
  return from;
}

io.on("connection", (socket) => {
  // ----- Register -----
  socket.on("register", async ({ name, email, password, about } = {}, cb) => {
    name = String(name || "").trim().slice(0, 20);
    email = String(email || "").trim().toLowerCase();
    password = String(password || "");
    about = String(about || "").trim().slice(0, 60);

    if (!name) return cb({ ok: false, error: "Please enter your name" });
    if (!EMAIL_RE.test(email)) return cb({ ok: false, error: "Please enter a valid email" });
    if (password.length < 6)
      return cb({ ok: false, error: "Password must be at least 6 characters" });
    if (findByEmail(email))
      return cb({ ok: false, error: "An account with this email already exists" });

    const hash = await bcrypt.hash(password, 10);
    if (findByEmail(email))
      return cb({ ok: false, error: "An account with this email already exists" });

    const id = genNumber();
    db.users[id] = {
      id, name, email, hash, about,
      created: new Date().toISOString(),
      contacts: [], incoming: [], lastRead: {},
    };
    const token = newSession(id);
    cb({ ok: true, id, token });
    attach(socket, id, token);
  });

  // ----- Login (email + password) -----
  socket.on("login", async ({ email, password } = {}, cb) => {
    email = String(email || "").trim().toLowerCase();
    const u = findByEmail(email);
    if (!u || !(await bcrypt.compare(String(password || ""), u.hash)))
      return cb({ ok: false, error: "Incorrect email or password" });
    const token = newSession(u.id);
    cb({ ok: true, token });
    attach(socket, u.id, token);
  });

  // ----- Restore the login after a refresh/reconnect -----
  socket.on("resume", (token, cb) => {
    const id = db.sessions[token];
    if (!id || !db.users[id]) return cb({ ok: false });
    cb({ ok: true });
    attach(socket, id, token);
  });

  // ----- Profile update -----
  socket.on("update-profile", ({ name, about } = {}, cb) => {
    const me = socketUser[socket.id];
    if (!me) return cb({ ok: false, error: "Please log in first" });
    name = String(name || "").trim().slice(0, 20);
    about = String(about || "").trim().slice(0, 60);
    if (!name) return cb({ ok: false, error: "Name cannot be empty" });
    db.users[me].name = name;
    db.users[me].about = about;
    save();
    pushState(me);
    pushToContacts(me);           // contacts see the new name
    cb({ ok: true });
  });

  // ----- Contacts (by number) -----
  socket.on("add-contact", (rawId, cb) => {
    const me = socketUser[socket.id];
    if (!me) return cb({ ok: false, error: "Please log in first" });
    const id = String(rawId || "").replace(/\D/g, "");
    const u = db.users[me];
    const target = db.users[id];

    if (!target) return cb({ ok: false, error: "No user found with this number" });
    if (id === me) return cb({ ok: false, error: "This is your own number" });
    if (u.contacts.includes(id))
      return cb({ ok: false, error: "This user is already in your contacts" });

    if (u.incoming.includes(id)) {       // they had already sent a request to me
      acceptFrom(me, id);
      return cb({ ok: true, msg: "Contact added" });
    }
    if (target.incoming.includes(me))
      return cb({ ok: false, error: "A request has already been sent" });

    target.incoming.push(me);
    save();
    pushState(id);
    cb({ ok: true, msg: "Request sent" });
  });

  socket.on("accept", (id) => {
    const me = socketUser[socket.id];
    if (!me || !db.users[me].incoming.includes(id)) return;
    acceptFrom(me, id);
  });

  socket.on("decline", (id) => {
    const me = socketUser[socket.id];
    if (!me) return;
    db.users[me].incoming = db.users[me].incoming.filter((x) => x !== id);
    save();
    pushState(me);
  });

  // ----- Chat (text): saved even if the receiver is offline -----
  socket.on("private", ({ to, text } = {}) => {
    const from = contactOf(socket, to);
    if (!from) return;
    text = String(text || "").trim().slice(0, 500);
    if (!text) return;
    addMessage({ from, to, type: "text", text });
  });

  // ----- Chat (voice message): file saved on disk, message saved in the database -----
  socket.on("voice", ({ to, audio, mime, duration } = {}) => {
    const from = contactOf(socket, to);
    if (!from) return;
    if (!Buffer.isBuffer(audio) || audio.length === 0 || audio.length > 1500000) return;
    mime = String(mime || "audio/webm").slice(0, 60);
    if (!/^audio\//.test(mime)) mime = "audio/webm";
    duration = Math.min(Math.max(parseInt(duration, 10) || 0, 0), 600);

    const file = crypto.randomBytes(16).toString("hex") + "." + extFor(mime);
    fs.writeFileSync(path.join(VOICE_DIR, file), audio);
    addMessage({ from, to, type: "voice", file, mime, duration });
  });

  // ----- Mark a conversation as read -----
  socket.on("read", (withId) => {
    const me = socketUser[socket.id];
    if (!me) return;
    const u = db.users[me];
    if (!u.contacts.includes(withId)) return;
    u.lastRead = u.lastRead || {};
    u.lastRead[withId] = Date.now();
    save();
    pushState(me);
  });

  socket.on("typing", ({ to, typing } = {}) => {
    const from = canReach(socket, to);
    if (!from) return;
    io.to(online[to]).emit("typing", { from, typing: !!typing });
  });

  // ----- Missed calls -----
  // caller tried to call someone who is offline
  socket.on("call-missed", ({ to, video } = {}) => {
    const from = contactOf(socket, to);
    if (!from || online[to]) return;
    addMessage({ from, to, type: "call", video: !!video });
  });

  // ----- WebRTC signaling -----
  ["call-offer", "call-answer", "ice", "call-reject"].forEach((ev) => {
    socket.on(ev, (data) => {
      if (!data) return;
      const from = canReach(socket, data.to);
      if (!from) return;
      io.to(online[data.to]).emit(ev, { ...data, from });
    });
  });

  // call-end also logs a missed call if the caller hung up before it was answered
  socket.on("call-end", (data) => {
    if (!data) return;
    const from = contactOf(socket, data.to);
    if (!from) return;
    if (data.missed) addMessage({ from, to: data.to, type: "call", video: !!data.video });
    if (online[data.to]) io.to(online[data.to]).emit("call-end", { from });
  });

  socket.on("disconnect", () => {
    const uid = socketUser[socket.id];
    delete socketUser[socket.id];
    delete socketToken[socket.id];
    if (uid && online[uid] === socket.id) {
      delete online[uid];
      pushToContacts(uid);               // contacts will see this user as offline
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("Server running: http://localhost:" + PORT));