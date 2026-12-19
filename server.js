const express = require("express");
const http = require("http");
const fs = require("fs");
const crypto = require("crypto");
const bcrypt = require("bcryptjs");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
// maxHttpBufferSize is raised so voice messages (binary audio) can pass through
const io = new Server(server, { maxHttpBufferSize: 2e6 });

app.use(express.static("public"));

// ---------- Database (simple JSON file) ----------
const DB_FILE = process.env.DB_FILE || "data.json";
let db = { users: {}, sessions: {} };
if (fs.existsSync(DB_FILE)) {
  try { db = JSON.parse(fs.readFileSync(DB_FILE, "utf8")); } catch (e) { console.error(e); }
}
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

// ---------- Online tracking ----------
const online = {};      // userId (number) -> socket.id
const socketUser = {};  // socket.id -> userId

function stateFor(uid) {
  const u = db.users[uid];
  return {
    me: { id: u.id, name: u.name, email: u.email, about: u.about || "", created: u.created },
    contacts: u.contacts.map((c) => ({ ...publicInfo(db.users[c]), online: !!online[c] })),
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

function attach(socket, uid) {
  const old = online[uid];
  if (old && old !== socket.id) {
    io.to(old).emit("kicked");          // the same account was opened somewhere else
    delete socketUser[old];
  }
  online[uid] = socket.id;
  socketUser[socket.id] = uid;
  pushState(uid);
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

// can this socket reach "to"? (must be a contact and online)
function canReach(socket, to) {
  const from = socketUser[socket.id];
  if (!from) return null;
  const u = db.users[from];
  if (!u || !u.contacts.includes(to) || !online[to]) return null;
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
      contacts: [], incoming: [],
    };
    const token = newSession(id);
    cb({ ok: true, id, token });
    attach(socket, id);
  });

  // ----- Login (email + password) -----
  socket.on("login", async ({ email, password } = {}, cb) => {
    email = String(email || "").trim().toLowerCase();
    const u = findByEmail(email);
    if (!u || !(await bcrypt.compare(String(password || ""), u.hash)))
      return cb({ ok: false, error: "Incorrect email or password" });
    const token = newSession(u.id);
    cb({ ok: true, token });
    attach(socket, u.id);
  });

  // ----- Restore the login after a refresh/reconnect -----
  socket.on("resume", (token, cb) => {
    const id = db.sessions[token];
    if (!id || !db.users[id]) return cb({ ok: false });
    cb({ ok: true });
    attach(socket, id);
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

  // ----- Chat (text) -----
  socket.on("private", ({ to, text } = {}) => {
    const from = canReach(socket, to);
    if (!from) return;
    text = String(text || "").trim().slice(0, 500);
    if (!text) return;
    io.to(online[to]).emit("private", { from, text });
  });

  // ----- Chat (voice message) -----
  socket.on("voice", ({ to, audio, mime, duration } = {}) => {
    const from = canReach(socket, to);
    if (!from) return;
    if (!Buffer.isBuffer(audio) || audio.length === 0 || audio.length > 1500000) return;
    mime = String(mime || "audio/webm").slice(0, 60);
    if (!/^audio\//.test(mime)) mime = "audio/webm";
    duration = Math.min(Math.max(parseInt(duration, 10) || 0, 0), 600);
    io.to(online[to]).emit("voice", { from, audio, mime, duration });
  });

  socket.on("typing", ({ to, typing } = {}) => {
    const from = canReach(socket, to);
    if (!from) return;
    io.to(online[to]).emit("typing", { from, typing: !!typing });
  });

  // ----- WebRTC signaling -----
  ["call-offer", "call-answer", "ice", "call-reject", "call-end"].forEach((ev) => {
    socket.on(ev, (data) => {
      if (!data) return;
      const from = canReach(socket, data.to);
      if (!from) return;
      io.to(online[data.to]).emit(ev, { ...data, from });
    });
  });

  socket.on("disconnect", () => {
    const uid = socketUser[socket.id];
    delete socketUser[socket.id];
    if (uid && online[uid] === socket.id) {
      delete online[uid];
      pushToContacts(uid);               // contacts will see this user as offline
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("Server running: http://localhost:" + PORT));