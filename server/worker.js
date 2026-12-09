// ============================================================
// d2cat — server tunggal (SATU file): akun + presence + chat +
// signaling WebRTC (voice/video call peer-to-peer).
// Media TIDAK lewat server ini — Worker cuma mak comblang
// (signaling) + kurir chat. STUN: stun.l.google.com:19302.
// Tanpa TURN di versi minimal ini (sebagian pasangan NAT galak
// bisa gagal nyambung media — batas yang disadari).
//
// Protokol WebSocket (JSON) di /ws:
//   -> {type:"register",username,email,password}
//   -> {type:"login",id,password}        id = username ATAU email
//   -> {type:"auth",token[,media:true]}  login ulang pakai token sesi
//   <- {type:"auth-ok",username,token} | {type:"auth-error",error}
//   <- {type:"users",list:[username...]}  (presence, key = username)
//   -> {type:"chat",to,body[,id][,media]}  <- {type:"chat",from,body,ts[,media]}
//      (v0.3.5: media = {id,kind:"image"|"video"|"file",mime,size,name?}
//       — file-nya SUDAH di-upload duluan lewat POST /api/upload,
//       frame chat cuma membawa referensinya, jadi routing, antrean
//       offline, dan chat-ack-nya persis pesan teks. Frame yang
//       diantar server membawa media.url = URL unduh bertanda tangan
//       (token di query, umur 24 jam) karena <img>/<video>/WebView
//       tidak bisa pasang header Authorization.)
// HTTP: POST /api/upload (v0.3.5) — header Authorization: Bearer
//   <token sesi>, body = byte file mentah (maks 16 MB → 413),
//   header X-Media-Kind: image|video|file, X-File-Name: nama asli.
//   File disimpan di KV binding MEDIA. Balas {ok,id,kind,size,mime,url}.
// HTTP: GET /api/file/<id> (v0.3.5) — auth via header Authorization
//   ATAU ?t=<token bertanda tangan>. kind "file" diunduh sebagai
//   attachment dengan nama asli; image/video disajikan inline.
//      (v0.3: tujuan offline → pesan DISIMPAN di Hub, diantar pas
//       dia login lagi sebagai chat biasa + flag "offline":true)
//      (v0.3.2: pengirim SELALU dapat tanda terima dari Hub:
//       <- {type:"chat-ack",to:<kanonik>,id?,status,reason?}
//       status "delivered" = tertulis ke socket peer yang hidup
//       (bukan basi), "queued" = masuk antrean offline,
//       "error" (+reason "not_registered") = nama tidak terdaftar.
//       "terkirim" sekarang fakta yang bisa diverifikasi, bukan
//       tebakan UI.)
//   -> {type:"chat-read",to}  (v0.3.2: peer membuka percakapan ini)
//      diteruskan ke pengirim sebagai {type:"chat-read",from}
//      → centang pengirim jadi biru ✓✓
//   -> {type:"chat-delete",to,id}  (v0.3.7: pengirim menghapus
//      pesannya sendiri — "hapus untuk semua orang")
//      diteruskan ke peer sebagai {type:"chat-delete",from,id};
//      kalau pesan aslinya masih duduk di antrean offline peer,
//      pesan itu DIBUANG dari antrean (tidak akan pernah diantar).
//   -> {type:"chat-edit",to,id,body}  (v0.3.7: pengirim mengedit
//      teks / keterangan media pesannya sendiri)
//      diteruskan ke peer sebagai {type:"chat-edit",from,id,body};
//      kalau pesan aslinya masih di antrean offline peer, body di
//      antrean DITULIS ULANG — yang diantar nanti teks barunya.
//      (Frame chat yang diantar server — live maupun dari antrean —
//      membawa "id" = id pesan milik pengirim, supaya peer bisa
//      mencocokkan delete/edit ini ke bubble yang benar.)
//   -> {type:"user-exists",to}   (v0.3: cek buat "chat baru")
//      <- {type:"user-exists-result",to,exists,online,username}
//   -> {type:"call-start",to,mode}   pra-cek panggilan (v0.2):
//      <- {type:"call-ok",to,mode}            target terdaftar + online
//      <- {type:"call-failed",reason,to}      reason: "not_registered"|"offline"
//   -> {type:"ringing",to}  (dari HP tujuan saat UI panggilan tampil)
//      diteruskan ke penelpon sebagai {type:"ringing",from}
//   -> {type:"call-offer"|"call-answer"|"ice"|"hangup",to,payload}
//      diteruskan ke target sebagai {type,from,payload}
//      <- {type:"call-log",from,mode,outcome,ts}   (v0.3.9, SERVER →
//      klien saja; frame ini dari klien diabaikan): catatan panggilan
//      yang berakhir TANPA jawaban, dicatat Hub dari urutan frame
//      yang cuma dia lihat utuh. outcome: "missed" (buat penerima:
//      penelepon menyerah pra-jawab / dering >35 dtk / penerima
//      offline pas call-start) | "declined" (buat penelepon:
//      penerima menolak pra-jawab). Panggilan yang terjawab tidak
//      dicatat. Pihak yang lagi offline menerimanya dari antrean
//      offline (dengan flag "offline":true) pas login lagi.
//   -> {type:"ping"}  <- {type:"pong"}
// HTTP: GET /api/turn (v0.3.4, diperluas v0.3.5) — header
//   Authorization: Bearer <token sesi> → {ok:true, iceServers:[...]}
//   berisi kredensial TURN Cloudflare Realtime berumur pendek
//   (TTL 1 jam) yang di-mint SERVER-SIDE dari TURN_KEY_ID/
//   TURN_API_TOKEN (secret Worker, tidak pernah keluar ke klien),
//   DITAMBAH kredensial coturn di VPS sendiri (TURN REST, secret
//   COTURN_SECRET) — kandidat turns:turn.vpnku.de5.net:443 saja
//   (entri :3478 dibuang di v0.3.8: mati di security group, cuma
//   membakar waktu alokasi di mode relay). Alasan coturn wajib ada (v0.3.5):
//   jalur VPN user (VLESS lewat Worker fleet) TIDAK membawa UDP
//   sama sekali DAN egress Worker tidak bisa membuka koneksi ke IP
//   anycast Cloudflare (turn.cloudflare.com itu anycast) — jadi di
//   jalur itu SEMUA kandidat Cloudflare mati sebelum mulai dan
//   panggilan menggantung di "connecting". coturn di IP publik
//   biasa (bukan anycast) menghilangkan ketergantungan itu.
//   iceTransportPolicy TIDAK dipaksa "relay" secara default — ICE
//   yang memilih; klien punya saklar "Paksa Relay (TCP)" sendiri.
// Password disimpan sebagai SHA-256(salt:password) + salt acak
// per user. Plaintext TIDAK pernah disimpan.
// ============================================================

// SATU-SATUNYA normalisasi nama di server: buang spasi pinggir,
// buang SEMUA "@" di depan, lowercase. User ngetik "@Ddfathu2",
// "DDFATHU2", " ddfathu2 " — semuanya harus jadi orang yang sama.
// Semua keputusan routing (presence, chat, signaling, exists,
// antrean offline, login) WAJIB lewat fungsi ini — tidak ada lagi
// routing pakai string mentah.
function normName(u) {
  return String(u || "").trim().replace(/^@+/, "").trim().toLowerCase();
}
// Bentuk bersih buat tampilan/echo: kapital dipertahankan.
function cleanName(u) {
  return String(u || "").trim().replace(/^@+/, "").trim();
}

const USER_RE = /^[a-zA-Z0-9_]{3,20}$/;
const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const SIGNAL_TYPES = ["call-offer", "call-answer", "ice", "hangup"];
// v0.3.9: batas dering sebelum Hub mencatat "tak terjawab" — 35 dtk
// tanpa call-answer sesudah call-offer pertama diteruskan.
const RING_TIMEOUT_MS = 35000;

function jresp(obj, status) {
  return new Response(JSON.stringify(obj), {
    status: status || 200,
    headers: { "content-type": "application/json" },
  });
}
function hexOf(buf) {
  return [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, "0")).join("");
}
function randHex(nBytes) {
  const a = new Uint8Array(nBytes);
  crypto.getRandomValues(a);
  return [...a].map((b) => b.toString(16).padStart(2, "0")).join("");
}
async function hashPw(salt, pw) {
  const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(salt + ":" + pw));
  return hexOf(buf);
}

// ---------------- media (v0.3.5): token unduh bertanda tangan ----
// <img>/<video>/WebView tidak bisa memasang header Authorization,
// jadi URL unduh membawa token HMAC: "<exp>.<sig base64url>" dengan
// sig = HMAC-SHA256(secret, id + "." + exp). Secret = env
// MEDIA_SIGN_SECRET (fallback dev buat tes lokal Miniflare).
// Umur 24 jam: cukup "short-lived" buat keamanan, dan pesan offline
// yang diantar belakangan selalu di-mint ULANG tokennya pas pengantaran.
const MEDIA_MAX = 16 * 1024 * 1024;
function signSecret(env) {
  return (env && env.MEDIA_SIGN_SECRET) || "d2cat-dev-sign-secret";
}
function b64url(buf) {
  return btoa(String.fromCharCode(...new Uint8Array(buf)))
    .replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
async function hmacSha256(secret, data) {
  const key = await crypto.subtle.importKey(
    "raw", new TextEncoder().encode(secret),
    { name: "HMAC", hash: "SHA-256" }, false, ["sign"]
  );
  return crypto.subtle.sign("HMAC", key, new TextEncoder().encode(data));
}
async function mintFileToken(env, id) {
  const exp = Math.floor(Date.now() / 1000) + 24 * 3600;
  const sig = await hmacSha256(signSecret(env), id + "." + exp);
  return exp + "." + b64url(sig);
}
async function fileUrl(env, id) {
  return "/api/file/" + id + "?t=" + (await mintFileToken(env, id));
}
async function checkFileToken(env, id, tok) {
  if (!tok || typeof tok !== "string") return false;
  const dot = tok.indexOf(".");
  if (dot < 1) return false;
  const exp = parseInt(tok.slice(0, dot), 10);
  if (!exp || exp < Math.floor(Date.now() / 1000)) return false;
  const want = b64url(await hmacSha256(signSecret(env), id + "." + exp));
  const got = tok.slice(dot + 1);
  if (got.length !== want.length) return false;
  let diff = 0;
  for (let i = 0; i < want.length; i++) diff |= want.charCodeAt(i) ^ got.charCodeAt(i);
  return diff === 0;
}
// Bentuk media yang sah dari frame chat klien — dibersihkan di
// server, klien tidak bisa menyuntikkan field liar ke frame antar.
function cleanMedia(m) {
  if (!m || typeof m !== "object") return null;
  const id = String(m.id || "");
  if (!/^[a-f0-9]{16,64}$/.test(id)) return null;
  const kind = ["image", "video", "file"].includes(m.kind) ? m.kind : null;
  if (!kind) return null;
  return {
    id,
    kind,
    mime: String(m.mime || "application/octet-stream").slice(0, 100),
    size: Math.max(0, Math.min(MEDIA_MAX, m.size | 0)),
    name: String(m.name || "").slice(0, 120),
  };
}
// Validasi token sesi dari header Authorization: Bearer → username
// kanonik / null. Dipakai /api/turn, /api/upload, /api/file.
async function sessionUser(req, env) {
  const auth = req.headers.get("Authorization") || "";
  const token = auth.startsWith("Bearer ") ? auth.slice(7).trim() : "";
  if (!token) return null;
  const stub = env.ACCOUNTS.get(env.ACCOUNTS.idFromName("global"));
  const sres = await stub.fetch("https://accounts/session", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ token }),
  });
  const s = await sres.json().catch(() => null);
  return s && s.ok ? s.username : null;
}

// ---------------- Durable Object: AKUN ----------------
export class Accounts {
  constructor(state, env) {
    this.state = state;
  }
  async fetch(req) {
    let body = {};
    try { body = await req.json(); } catch (e) { /* body kosong */ }
    const path = new URL(req.url).pathname;
    if (path === "/register") return jresp(await this.register(body));
    if (path === "/verify") return jresp(await this.verify(body));
    if (path === "/session") return jresp(await this.session(body));
    if (path === "/exists") return jresp(await this.exists(body));
    return jresp({ ok: false, error: "unknown accounts path" }, 404);
  }
  async newSession(username) {
    const token = randHex(24);
    await this.state.storage.put("s:" + token, username);
    return token;
  }
  async register(b) {
    const username = cleanName(b.username);
    const email = String(b.email || "").trim();
    const password = String(b.password || "");
    if (!USER_RE.test(username)) return { ok: false, error: "Username 3-20 huruf/angka/underscore" };
    if (!EMAIL_RE.test(email)) return { ok: false, error: "Format email salah" };
    if (password.length < 4) return { ok: false, error: "Password minimal 4 karakter" };
    const ul = username.toLowerCase();
    const el = email.toLowerCase();
    if (await this.state.storage.get("u:" + ul)) return { ok: false, error: "Username sudah dipakai" };
    if (await this.state.storage.get("e:" + el)) return { ok: false, error: "Email sudah terdaftar" };
    const salt = randHex(16);
    const hash = await hashPw(salt, password);
    await this.state.storage.put("u:" + ul, { username, email, salt, hash });
    await this.state.storage.put("e:" + el, ul);
    const token = await this.newSession(username);
    return { ok: true, username, token };
  }
  async verify(b) {
    // id dibersihkan dulu: "@ddfathu" yang diketik user BUKAN email —
    // "@" di depan dibuang sebelum memutuskan email vs username
    // (username tidak pernah mengandung "@", email selalu).
    const id = normName(b.id || b.username || "");
    const password = String(b.password || "");
    let ul = id;
    if (id.includes("@")) {
      ul = await this.state.storage.get("e:" + id);
      if (!ul) return { ok: false, error: "Akun tidak ditemukan" };
    }
    const rec = await this.state.storage.get("u:" + ul);
    if (!rec) return { ok: false, error: "Akun tidak ditemukan" };
    const hash = await hashPw(rec.salt, password);
    if (hash !== rec.hash) return { ok: false, error: "Password salah" };
    const token = await this.newSession(rec.username);
    return { ok: true, username: rec.username, token };
  }
  async session(b) {
    const token = String(b.token || "");
    if (!token) return { ok: false, error: "Token kosong" };
    const username = await this.state.storage.get("s:" + token);
    if (!username) return { ok: false, error: "Sesi tidak valid, login lagi" };
    return { ok: true, username };
  }
  async exists(b) {
    const username = normName(b.username);
    if (!username) return { ok: false, error: "Username kosong" };
    const rec = await this.state.storage.get("u:" + username);
    return { ok: true, exists: !!rec, username: rec ? rec.username : null };
  }
}

// ---------------- Durable Object: HUB (presence/chat/signaling) ----------------
export class Hub {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.pruneMsCache = null;
    this.ringMsCache = null;
  }
  // Batas dering panggilan tak terjawab: default RING_TIMEOUT_MS
  // (35 dtk); bisa diperkecil buat tes lokal lewat header
  // x-ring-ms (pola yang sama seperti x-prune-ms, JANGAN di live).
  async ringMs() {
    if (this.ringMsCache) return this.ringMsCache;
    const v = await this.state.storage.get("cfg:ringMs");
    this.ringMsCache = v && v >= 1000 ? v : RING_TIMEOUT_MS;
    return this.ringMsCache;
  }
  // Jendela zombie: socket utama tanpa aktivitas > pruneMs → dipangkas
  // oleh alarm. Default 60 dtk; bisa diperkecil buat tes lokal lewat
  // header x-prune-ms (disimpan di storage DO, JANGAN dipakai di live).
  async pruneMs() {
    if (this.pruneMsCache) return this.pruneMsCache;
    const v = await this.state.storage.get("cfg:pruneMs");
    this.pruneMsCache = v && v >= 1000 ? v : 60000;
    return this.pruneMsCache;
  }
  tickMs(prune) {
    return Math.max(500, Math.min(30000, Math.floor(prune / 2)));
  }
  async ensureAlarm() {
    const prune = await this.pruneMs();
    const want = Date.now() + this.tickMs(prune);
    const cur = await this.state.storage.getAlarm();
    if (cur == null || cur > want) await this.state.storage.setAlarm(want);
  }
  async alarm() {
    const prune = await this.pruneMs();
    const now = Date.now();
    let changed = false;
    for (const ws of this.sockets()) {
      const a = this.att(ws);
      if (!a.authed || a.media) continue; // media socket tidak dipangkas
      if (now - (a.seen || 0) > prune) {
        // zombie: socket kelihatan tersambung tapi pemiliknya sudah mati
        for (const t of this.allSocketsOf(a.username)) {
          if (t !== ws) this.send(t, { type: "hangup", from: a.username, payload: { reason: "peer-offline" } });
        }
        try { ws.close(4001, "stale"); } catch (e) { /* abaikan */ }
        changed = true;
      }
    }
    if (changed) this.broadcastUsers();
    // v0.3.9: periksa sesi dering kedaluwarsa (timeout 35 dtk).
    const nextCallDeadline = await this.expireCallSessions(now);
    let any = false;
    for (const ws of this.sockets()) {
      const a = this.att(ws);
      if (a.authed && !a.media) { any = true; break; }
    }
    // Alarm berikutnya: tick pangkas biasa, ATAU deadline sesi
    // dering terdekat — mana yang lebih dulu. Sesi yang masih
    // menunggu TIDAK boleh kehilangan alarm cuma karena dua pihak
    // lagi tidak punya socket utama hidup.
    let nextAlarm = any ? Date.now() + this.tickMs(prune) : null;
    if (nextCallDeadline != null && (nextAlarm == null || nextCallDeadline < nextAlarm)) nextAlarm = nextCallDeadline;
    if (nextAlarm != null) await this.state.storage.setAlarm(nextAlarm);
  }
  async fetch(req) {
    if (req.headers.get("Upgrade") !== "websocket") {
      return new Response("websocket only", { status: 426 });
    }
    const pm = parseInt(req.headers.get("x-prune-ms") || "0", 10);
    if (pm >= 1000) {
      this.pruneMsCache = pm;
      await this.state.storage.put("cfg:pruneMs", pm);
    }
    const rm = parseInt(req.headers.get("x-ring-ms") || "0", 10);
    if (rm >= 1000) {
      this.ringMsCache = rm;
      await this.state.storage.put("cfg:ringMs", rm);
    }
    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    this.state.acceptWebSocket(server);
    server.serializeAttachment({ authed: false, media: false, username: null, seen: Date.now() });
    await this.ensureAlarm();
    return new Response(null, { status: 101, webSocket: client });
  }
  accounts() {
    const id = this.env.ACCOUNTS.idFromName("global");
    return this.env.ACCOUNTS.get(id);
  }
  async accountsCall(path, body) {
    const res = await this.accounts().fetch("https://accounts" + path, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body || {}),
    });
    return res.json();
  }
  sockets() {
    return this.state.getWebSockets();
  }
  att(ws) {
    try { return ws.deserializeAttachment() || {}; } catch (e) { return {}; }
  }
  send(ws, obj) {
    try { ws.send(JSON.stringify(obj)); } catch (e) { /* socket mati */ }
  }
  // Kunci presence = normName(): "@Ddfathu2", "ddfathu2", " DDFATHU2 "
  // adalah orang yang sama. Nama kanonik (sesuai daftar) cuma buat
  // tampilan / field "from".
  keyOf(u) {
    return normName(u);
  }
  // Socket utama yang diam lebih lama dari jendela prune = MAYAT buat
  // routing, WALAUPUN masih terdaftar di getWebSockets(): handshake
  // close zombie bisa menggantung lama (peer beku tidak menjawab), dan
  // chat yang dikirim ke mayat hilang total — tidak masuk antrean
  // offline. (Terbukti live 2026-12-09: balasan APK ke tab Chrome yang
  // dibekukan >60 dtk lenyap persis lewat lubang ini.)
  stale(a) {
    if (!a || !a.authed || a.media) return false;
    const prune = this.pruneMsCache || 60000;
    return Date.now() - (a.seen || 0) > prune;
  }
  mainSocketOf(username) {
    const k = this.keyOf(username);
    for (const ws of this.sockets()) {
      const a = this.att(ws);
      if (a.authed && !a.media && !this.stale(a) && this.keyOf(a.username) === k) return ws;
    }
    return null;
  }
  // Cari user online by kunci lowercase → username kanonik / null.
  findOnline(to) {
    const s = this.mainSocketOf(to);
    return s ? this.att(s).username : null;
  }
  // ---- antrean pesan offline (per user, maks 200, urutan masuk) ----
  async storeOffline(canonical, from, body, ts, media, id) {
    const key = "q:" + this.keyOf(canonical);
    const q = (await this.state.storage.get(key)) || [];
    const entry = { from, body, ts };
    if (media) entry.media = media;
    // v0.3.7: id pesan pengirim ikut disimpan — kunci pencocokan
    // chat-delete/chat-edit yang datang selagi pesan ini masih
    // mengantre (lihat applyQueueAction).
    if (id != null) entry.id = id;
    q.push(entry);
    while (q.length > 200) q.shift();
    await this.state.storage.put(key, q);
  }
  // v0.3.7: terapkan chat-delete/chat-edit ke antrean offline milik
  // TUJUAN. Pesan asli yang masih mengantre di sana: delete →
  // dibuang (tidak akan pernah diantar); edit → body-nya ditulis
  // ulang (yang diantar nanti teks barunya, bukan yang lama).
  // Pencocokan: id pesan + pengirim (normName dua-duanya).
  async applyQueueAction(to, fromUser, type, id, body) {
    const key = "q:" + this.keyOf(to);
    const q = await this.state.storage.get(key);
    if (!q || !q.length) return;
    const fk = this.keyOf(fromUser);
    let changed = false;
    const out = [];
    for (const e of q) {
      if (e.id != null && String(e.id) === id && this.keyOf(e.from) === fk) {
        changed = true;
        if (type === "chat-delete") continue; // buang dari antrean
        e.body = String(body || ""); // chat-edit: tulis ulang body/caption
      }
      out.push(e);
    }
    if (changed) await this.state.storage.put(key, out);
  }
  // ---- v0.3.9: catatan panggilan tak terjawab / ditolak ----
  // Hub SATU-SATUNYA pihak yang melihat urutan call-offer →
  // call-answer / hangup dari DUA sisi, jadi dialah pencatatnya
  // (klien tidak bisa memalsukan catatan: frame "call-log" dari
  // klien tidak punya cabang handler — diabaikan). Sesi disimpan di
  // storage DO ("call:<kunciPenelepon>><kunciPenerima>") supaya
  // tahan hibernasi/eviction DO, dan alarm yang sudah ada yang
  // memeriksa kedaluwarsanya.
  callKey(caller, callee) {
    return "call:" + this.keyOf(caller) + ">" + this.keyOf(callee);
  }
  async openCallSession(caller, callee, mode) {
    const key = this.callKey(caller, callee);
    const existing = await this.state.storage.get(key);
    if (existing) return; // offer pertama yang membuka sesi
    await this.state.storage.put(key, { caller, callee, mode: mode || "voice", ts: Date.now() });
    // Alarm harus bangun pas dering kedaluwarsa, bukan cuma pas
    // tick pangkas zombie berikutnya.
    const dl = Date.now() + (await this.ringMs());
    const cur = await this.state.storage.getAlarm();
    if (cur == null || cur > dl) await this.state.storage.setAlarm(dl);
  }
  // Antar catatan ke SATU pihak: live ke semua socket-nya kalau
  // socket utamanya hidup, selain itu masuk antrean offline
  // (entri ber-kind "call-log" — diantar deliverQueue seperti chat).
  async emitCallLog(toCanonical, fromCanonical, mode, outcome, ts) {
    const frame = { type: "call-log", from: fromCanonical, mode: mode || "voice", outcome, ts: ts || Date.now() };
    if (this.mainSocketOf(toCanonical)) {
      for (const t of this.allSocketsOf(toCanonical)) this.send(t, frame);
      return;
    }
    const key = "q:" + this.keyOf(toCanonical);
    const q = (await this.state.storage.get(key)) || [];
    q.push({ from: fromCanonical, body: "", ts: frame.ts, kind: "call-log", mode: frame.mode, outcome });
    while (q.length > 200) q.shift();
    await this.state.storage.put(key, q);
  }
  // call-answer sampai → sesi selesai TANPA catatan (panggilan
  // terjawab bukan "tak terjawab"). Pengirim answer = penerima.
  async resolveCallAnswer(callee, caller) {
    await this.state.storage.delete(this.callKey(caller, callee));
  }
  // hangup pra-jawab menentukan hasil; hangup SESUDAH jawab tidak
  // menemukan sesi (sudah dihapus di answer) → tidak ada catatan.
  //   pengirim = penelepon → penerima dapat "missed"
  //   pengirim = penerima  → penelepon dapat "declined"
  async resolveCallHangup(sender, to, payload) {
    const k1 = this.callKey(sender, to);
    const s1 = await this.state.storage.get(k1);
    if (s1) {
      await this.state.storage.delete(k1);
      await this.emitCallLog(s1.callee, s1.caller, s1.mode, "missed", s1.ts);
      return;
    }
    const k2 = this.callKey(to, sender);
    const s2 = await this.state.storage.get(k2);
    if (s2) {
      await this.state.storage.delete(k2);
      await this.emitCallLog(s2.caller, s2.callee, s2.mode, "declined", s2.ts);
    }
  }
  // Dipanggil alarm(): sesi yang deringnya lewat RING_TIMEOUT_MS
  // tanpa jawaban → "missed" buat penerima + hangup timeout ke dua
  // sisi (dari pihak seberang, reason "ring-timeout") supaya UI
  // dua-duanya berhenti berdering/memanggil. Return: deadline sesi
  // terdekat yang masih hidup (buat penjadwalan alarm berikutnya).
  async expireCallSessions(now) {
    let next = null;
    let sessions = null;
    try { sessions = await this.state.storage.list({ prefix: "call:" }); } catch (e) { return null; }
    const ring = await this.ringMs();
    for (const [k, s] of sessions) {
      const dl = (s.ts || 0) + ring;
      if (now >= dl) {
        await this.state.storage.delete(k);
        await this.emitCallLog(s.callee, s.caller, s.mode, "missed", s.ts);
        for (const t of this.allSocketsOf(s.callee))
          this.send(t, { type: "hangup", from: s.caller, payload: { reason: "ring-timeout" } });
        for (const t of this.allSocketsOf(s.caller))
          this.send(t, { type: "hangup", from: s.callee, payload: { reason: "ring-timeout" } });
      } else if (next == null || dl < next) {
        next = dl;
      }
    }
    return next;
  }
  async deliverQueue(ws, username) {
    const key = "q:" + this.keyOf(username);
    const q = await this.state.storage.get(key);
    if (!q || !q.length) return;
    for (const m of q) {
      // v0.3.9: entri catatan panggilan — diantar sebagai frame
      // call-log (bukan chat), flag offline ikut seperti chat.
      if (m.kind === "call-log") {
        this.send(ws, { type: "call-log", from: m.from, mode: m.mode || "voice", outcome: m.outcome || "missed", ts: m.ts, offline: true });
        continue;
      }
      const out = { type: "chat", from: m.from, body: m.body, ts: m.ts, offline: true };
      // v0.3.7: id pengirim ikut diantar — peer membutuhkannya
      // buat mencocokkan chat-delete/chat-edit belakangan.
      if (m.id != null) out.id = m.id;
      // Token unduh media di-mint ULANG pas pengantaran — token yang
      // dibuat pas pengiriman mungkin sudah kedaluwarsa pas penerima
      // login lagi berhari-hari kemudian.
      if (m.media) out.media = { ...m.media, url: await fileUrl(this.env, m.media.id) };
      this.send(ws, out);
    }
    await this.state.storage.delete(key);
  }
  allSocketsOf(username) {
    const k = this.keyOf(username);
    const out = [];
    for (const ws of this.sockets()) {
      const a = this.att(ws);
      // stale() cuma true buat socket utama — socket media tidak pernah
      // dianggap basi (sama seperti pengecualian di alarm()).
      if (a.authed && !this.stale(a) && this.keyOf(a.username) === k) out.push(ws);
    }
    return out;
  }
  // excludeWs: socket yang lagi tutup JANGAN dihitung — kalau dihitung,
  // daftar yang ke-broadcast masih memuat orang yang baru pergi dan
  // klien lain menampilkannya sebagai masih online (presence basi).
  broadcastUsers(excludeWs) {
    const set = new Set();
    for (const ws of this.sockets()) {
      if (ws === excludeWs) continue;
      const a = this.att(ws);
      if (a.authed && !a.media && a.username && !this.stale(a)) set.add(a.username);
    }
    const msg = { type: "users", list: [...set].sort() };
    for (const ws of this.sockets()) {
      if (ws === excludeWs) continue;
      const a = this.att(ws);
      if (a.authed && !a.media) this.send(ws, msg);
    }
  }
  async webSocketMessage(ws, raw) {
    let msg = null;
    try { msg = JSON.parse(typeof raw === "string" ? raw : new TextDecoder().decode(raw)); }
    catch (e) { return; }
    if (!msg || typeof msg.type !== "string") return;
    const a = this.att(ws);
    // aktivitas apa pun (termasuk ping) = tanda hidup buat pemangkas zombie
    a.seen = Date.now();
    try { ws.serializeAttachment(a); } catch (e) { /* abaikan */ }

    // ---- sebelum auth: cuma register/login/auth ----
    if (!a.authed) {
      let r = null;
      if (msg.type === "register") r = await this.accountsCall("/register", msg);
      else if (msg.type === "login") r = await this.accountsCall("/verify", msg);
      else if (msg.type === "auth") r = await this.accountsCall("/session", msg);
      else { this.send(ws, { type: "auth-error", error: "Login dulu" }); return; }
      if (!r || !r.ok) {
        this.send(ws, { type: "auth-error", error: (r && r.error) || "Auth gagal" });
        return;
      }
      const media = !!msg.media;
      ws.serializeAttachment({ authed: true, media, username: r.username, seen: Date.now() });
      await this.ensureAlarm();
      if (!media) {
        // satu koneksi utama per akun: koneksi lama diganti
        for (const other of this.sockets()) {
          if (other === ws) continue;
          const oa = this.att(other);
          if (oa.authed && !oa.media && this.keyOf(oa.username) === this.keyOf(r.username)) {
            this.send(other, { type: "notice", error: "Akun login di tempat lain" });
            try { other.close(4000, "replaced"); } catch (e) { /* abaikan */ }
          }
        }
      }
      this.send(ws, { type: "auth-ok", username: r.username, token: r.token || msg.token || null });
      if (!media) {
        this.broadcastUsers();
        // antar pesan yang masuk selama user ini offline (sesudah auth-ok)
        await this.deliverQueue(ws, r.username);
      }
      return;
    }

    // ---- sesudah auth ----
    // Klien yang sempat basi lalu hidup lagi (tab Chrome dibekukan
    // melewati jendela prune, lalu dibuka lagi): antar antrean
    // offline-nya begitu dia ngomong lagi — jangan tunggu login ulang.
    // (seen barusan diperbarui di atas, jadi socket ini sudah segar.)
    if (!a.media) await this.deliverQueue(ws, a.username);
    if (msg.type === "ping") { this.send(ws, { type: "pong" }); return; }
    if (msg.type === "users") {
      const set = new Set();
      for (const s of this.sockets()) {
        const sa = this.att(s);
        if (sa.authed && !sa.media && sa.username) set.add(sa.username);
      }
      this.send(ws, { type: "users", list: [...set].sort() });
      return;
    }
    const to = cleanName(msg.to);
    if (msg.type === "user-exists") {
      // Cek buat "chat baru": terdaftar? online? (username kanonik disertakan)
      const canonical = this.findOnline(to);
      if (canonical) {
        this.send(ws, { type: "user-exists-result", to, exists: true, online: true, username: canonical });
        return;
      }
      const ex = await this.accountsCall("/exists", { username: to });
      const exists = !!(ex && ex.ok && ex.exists);
      this.send(ws, {
        type: "user-exists-result", to,
        exists, online: false,
        username: exists ? ex.username : null,
      });
      return;
    }
    if (msg.type === "call-start") {
      // Pra-cek panggilan: bedakan belum terdaftar vs offline vs online.
      const canonical = this.findOnline(to);
      if (!canonical) {
        const ex = await this.accountsCall("/exists", { username: to });
        if (ex && ex.ok && ex.exists) {
          this.send(ws, { type: "call-failed", reason: "offline", to });
          // v0.3.9: penerima lagi offline → panggilan ini tetap
          // tercatat "tak terjawab" di antrean offline-nya (dia
          // melihatnya pas login lagi). Penelepon tetap menerima
          // call-failed/offline seperti sebelumnya.
          await this.emitCallLog(ex.username, a.username, msg.mode || "voice", "missed", Date.now());
        } else {
          this.send(ws, { type: "call-failed", reason: "not_registered", to });
        }
        return;
      }
      this.send(ws, { type: "call-ok", to: canonical, mode: msg.mode || "voice" });
      return;
    }
    if (msg.type === "ringing") {
      // HP tujuan sudah menampilkan UI panggilan → kabari penelpon.
      for (const t of this.allSocketsOf(to)) this.send(t, { type: "ringing", from: a.username });
      return;
    }
    if (msg.type === "chat-read") {
      // Peer membuka percakapan → kabari pengirim (centang biru).
      // Klon persis cabang "ringing": relay ke semua socket pengirim.
      for (const t of this.allSocketsOf(to)) this.send(t, { type: "chat-read", from: a.username });
      return;
    }
    if (msg.type === "chat-delete" || msg.type === "chat-edit") {
      // v0.3.7: hapus/edit pesan SENDIRI (semantik WA "untuk semua
      // orang"). Klon pola relay chat-read (fire-and-forget, tanpa
      // ack) + satu tambahan: pesan asli yang masih mengantre di
      // antrean offline tujuan diterapkan di tempat — delete
      // membuangnya, edit menulis ulang body-nya — supaya login
      // peer berikutnya tidak menghidupkan teks yang sudah
      // dihapus/diedit. Relay langsung ke socket peer yang hidup
      // dikirim juga (idempoten: id yang tidak dikenal diabaikan
      // klien).
      const id = String(msg.id || "");
      if (id) {
        await this.applyQueueAction(to, a.username, msg.type, id, msg.body);
        const out = { type: msg.type, from: a.username, id };
        if (msg.type === "chat-edit") out.body = String(msg.body || "");
        for (const t of this.allSocketsOf(to)) this.send(t, out);
      }
      return;
    }
    if (msg.type === "chat") {
      const body = String(msg.body || "");
      const ts = Date.now();
      // v0.3.5: frame boleh membawa media (file sudah di-upload
      // duluan lewat /api/upload). Media divalidasi/dibersihkan di
      // sini, lalu diperlakukan PERSIS seperti teks: routing,
      // antrean offline, ack — satu jalur, tidak ada cabang khusus.
      const media = cleanMedia(msg.media);
      // Tanda terima buat pengirim (v0.3.2): id klien digema balik
      // biar bubble yang tepat yang dicentang. "to" di ack = nama
      // KANONIK penerima, bukan string mentah yang diketik.
      const ack = { type: "chat-ack" };
      if (msg.id != null) ack.id = msg.id;
      const target = this.mainSocketOf(to);
      if (target) {
        const out = { type: "chat", from: a.username, body, ts };
        // v0.3.7: id pesan pengirim ikut diantar — peer menyimpannya
        // di bubble-nya buat mencocokkan chat-delete/chat-edit.
        if (msg.id != null) out.id = msg.id;
        if (media) out.media = { ...media, url: await fileUrl(this.env, media.id) };
        this.send(target, out);
        ack.to = this.att(target).username;
        ack.status = "delivered";
        this.send(ws, ack);
        return;
      }
      // Tujuan tidak online/basi: kalau terdaftar → SIMPAN, diantar
      // pas dia login lagi (ack "queued"). Kalau nama ngawur →
      // ack "error" + pesan error lama (klien web menampilkannya).
      const ex = await this.accountsCall("/exists", { username: to });
      if (ex && ex.ok && ex.exists) {
        await this.storeOffline(ex.username, a.username, body, ts, media, msg.id);
        ack.to = ex.username;
        ack.status = "queued";
        this.send(ws, ack);
      } else {
        ack.to = to;
        ack.status = "error";
        ack.reason = "not_registered";
        this.send(ws, ack);
        this.send(ws, { type: "error", error: "Nama @" + to + " belum terdaftar" });
      }
      return;
    }
    if (SIGNAL_TYPES.includes(msg.type)) {
      const targets = this.allSocketsOf(to);
      // v0.3.9: sesi dering lahir di call-offer PERTAMA (bukan
      // restart — itu renegosiasi di panggilan yang sudah hidup).
      const isNewOffer = msg.type === "call-offer" && !(msg.payload && msg.payload.restart);
      if (isNewOffer && !targets.length) {
        // Penerima hilang di antara call-start dan offer: panggilan
        // tidak pernah berdering di sisinya → catat "missed" ke
        // antrean offline-nya, jangan buka sesi.
        const ex = await this.accountsCall("/exists", { username: to });
        if (ex && ex.ok && ex.exists) {
          await this.emitCallLog(ex.username, a.username, (msg.payload && msg.payload.mode) || "voice", "missed", Date.now());
        }
        this.send(ws, { type: "error", error: "@" + to + " sedang offline" });
        return;
      }
      if (!targets.length) { this.send(ws, { type: "error", error: "@" + to + " sedang offline" }); return; }
      if (isNewOffer) {
        await this.openCallSession(a.username, this.att(targets[0]).username, (msg.payload && msg.payload.mode) || "voice");
      }
      for (const t of targets) this.send(t, { type: msg.type, from: a.username, payload: msg.payload || null });
      // Sesudah relay: answer menutup sesi tanpa catatan; hangup
      // pra-jawab dicatat resolveCallHangup (missed / declined).
      if (msg.type === "call-answer") await this.resolveCallAnswer(a.username, to);
      else if (msg.type === "hangup") await this.resolveCallHangup(a.username, to, msg.payload);
      return;
    }
  }
  async webSocketClose(ws) {
    const a = this.att(ws);
    if (a.authed && !a.media && a.username) {
      // kabari semua media socket milik user ini supaya halaman call nutup
      for (const t of this.allSocketsOf(a.username)) {
        if (t !== ws) this.send(t, { type: "hangup", from: a.username, payload: { reason: "peer-offline" } });
      }
    }
    // broadcast SEGERA dan socket yang tutup tidak dihitung lagi
    this.broadcastUsers(ws);
  }
  async webSocketError(ws) {
    this.broadcastUsers(ws);
  }
}

// ---------------- Klien web tes (halaman tunggal di /) ----------------
const PAGE = `<!doctype html>
<html lang="id"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>d2cat — tes web</title>
<style>
body{font-family:system-ui,sans-serif;margin:0;background:#0b141a;color:#e9edef}
header{background:#1f2c34;padding:10px 14px;font-weight:700}
main{max-width:760px;margin:0 auto;padding:12px}
input,button{font-size:15px;padding:9px;border-radius:8px;border:1px solid #2a3942;background:#1f2c34;color:#e9edef}
button{background:#00a884;border:none;cursor:pointer;font-weight:600}
button.red{background:#c0392b} button.grey{background:#374248}
/* v0.3.7: tombol PANGGILAN selalu hijau terang + teks putih —
   tidak boleh kelihatan abu/mati (user: "orang awam ngira mati
   tuh tombol"). Abu-abu cuma buat tombol non-panggilan. */
#bVoice,#bVideo,#bDialVoice,#bDialVideo{background:#00a884;color:#fff}
.row{display:flex;gap:8px;margin:6px 0}.row>*{flex:1}
#users button,#convs button{display:block;width:100%;text-align:left;margin:4px 0;background:#1f2c34}
.badge{background:#00a884;color:#fff;border-radius:10px;padding:0 7px;font-size:12px;margin-left:6px}
.snip{color:#8696a0;font-size:13px}
#chat{height:38vh;overflow-y:auto;background:#111b21;border-radius:10px;padding:10px;margin:8px 0}
.msg{margin:4px 0}.me{text-align:right}.me span{background:#005c4b}
.msg span{display:inline-block;background:#1f2c34;padding:7px 10px;border-radius:10px;max-width:80%}
video{background:#000;border-radius:10px;width:48%}
.hide{display:none}
#status,#status2{color:#8696a0;font-size:13px;margin:6px 0}
</style></head><body>
<header>🐱 d2cat — klien tes web</header>
<main>
<div id="authBox">
  <div class="row">
    <button id="tabMasuk">Masuk</button>
    <button id="tabDaftar" class="grey">Daftar</button>
  </div>
  <div id="formMasuk">
    <div class="row"><input id="fId" placeholder="username / email"></div>
    <div class="row"><input id="fPw" type="password" placeholder="password"></div>
    <div class="row"><button id="bLogin">Masuk</button></div>
  </div>
  <div id="formDaftar" class="hide">
    <div class="row"><input id="fUser" placeholder="username"></div>
    <div class="row"><input id="fEmail" placeholder="email"></div>
    <div class="row"><input id="fPw2" type="password" placeholder="password"></div>
    <div class="row"><button id="bReg">Daftar</button></div>
  </div>
  <div id="status">Belum terhubung.</div>
</div>
<div id="appBox" class="hide">
  <div id="status2"></div>
  <div class="row">
    <button id="tabChatBtn">💬 Chat</button>
    <button id="tabOnlineBtn" class="grey">👥 Online</button>
  </div>
  <div id="tabChat">
    <div class="row"><input id="fNew" placeholder="Chat baru: ketik username / @username"><button id="bNew" style="flex:0 0 110px">Mulai Chat</button></div>
    <div class="row" style="align-items:center;gap:10px"><div id="fRelay" role="switch" aria-checked="false" title="Paksa Relay (TCP)" style="flex:0 0 auto;width:46px;height:26px;border-radius:13px;background:#374248;position:relative;cursor:pointer;transition:background .15s"><div id="fRelayKnob" style="position:absolute;top:3px;left:3px;width:20px;height:20px;border-radius:50%;background:#fff;transition:left .15s"></div></div><span style="flex:1">Paksa Relay (TCP) — buat jalur tanpa UDP</span></div>
    <div id="convs"></div>
    <h3 id="chatTitle">Pilih / mulai chat dulu</h3>
    <div class="row">
      <button id="bVoice">📞 Panggil</button>
      <button id="bVideo">🎥 Video</button>
      <button id="bHang" class="red hide">Tutup</button>
    </div>
    <div id="callBox" class="hide">
      <audio id="aRemote" autoplay></audio>
      <video id="vRemote" autoplay playsinline></video>
      <video id="vLocal" autoplay playsinline muted></video>
    </div>
    <div id="incoming" class="hide"></div>
    <div id="chat"></div>
    <div id="capBox" class="hide" style="background:#111b21;border-radius:10px;padding:10px;margin:8px 0">
      <div id="capPrev"></div>
      <div class="row"><input id="fCap" placeholder="Tulis keterangan..."><button id="bCapSend" style="flex:0 0 90px">Kirim</button><button id="bCapCancel" class="grey" style="flex:0 0 80px">Batal</button></div>
    </div>
    <div class="row"><button id="bFoto" style="flex:0 0 54px">📷</button><button id="bAttach" style="flex:0 0 54px">📎</button><input id="fMsg" placeholder="Ketik pesan..."><button id="bSend" style="flex:0 0 90px">Kirim</button></div>
    <input type="file" id="fFoto" accept="image/*,video/*" class="hide">
    <input type="file" id="fFile" class="hide">
  </div>
  <div id="tabOnline" class="hide">
    <div class="row"><input id="fDial" placeholder="Ketik username / @username, terus pencet Panggil"></div>
    <div class="row"><button id="bDialVoice">📞 Panggil</button><button id="bDialVideo">🎥 Video</button></div>
    <h3>Online — klik buat buka chat</h3>
    <div id="users"></div>
    <div class="row"><button id="bOut" class="grey">Logout</button></div>
  </div>
</div>
<div id="msgMenu" class="hide" style="position:fixed;left:0;right:0;bottom:0;background:#1f2c34;padding:10px;z-index:50;border-top:1px solid #2a3942;max-width:760px;margin:0 auto">
  <div class="row"><button id="mCopy" class="grey">📋 Salin</button></div>
  <div class="row"><button id="mEdit" class="grey">✏️ Edit</button></div>
  <div class="row"><button id="mDel" class="red">🗑️ Hapus</button></div>
  <div class="row"><button id="mCancel" class="grey">Batal</button></div>
</div>
</main>
<script>
var ws=null, me=null, peer=null, pc=null, localStream=null, pendingIce=[], pendingMode=null, pendingNew=null;
var convs={};
// v0.3.4: iceServers diambil dari /api/turn (STUN + TURN udp/tcp/
// turns-TLS dari Cloudflare, kredensial berumur pendek di-mint
// server). Gagal ambil → jatuh ke STUN Google saja, panggilan tetap
// jalan seperti dulu. ICE yang memilih jalurnya (bukan relay-only).
var STUN0={urls:"stun:stun.l.google.com:19302"};
var iceCfg={iceServers:[STUN0]};
var icePromise=null;
var turnOkWeb=false;
function ensureIce(){
  if(icePromise)return icePromise;
  icePromise=(async function(){
    // v0.3.8: sama seperti call.html — mode relay tanpa daftar
    // TURN = PC "relay" berisi nol server relay = tidak akan
    // pernah nyambung. Pas saklar relay ON, coba sampai 3x;
    // turnOkWeb menentukan pcCfg boleh menerapkan policy relay.
    var attempts=relayOn()?3:1;
    for(var i=1;i<=attempts;i++){
      try{
        if(typeof fetch!=="function")return;
        var tok=localStorage.getItem("d2cat-token");
        var r=await fetch("/api/turn",{headers:tok?{Authorization:"Bearer "+tok}:{}});
        var d=await r.json();
        if(d&&d.ok&&Array.isArray(d.iceServers)&&d.iceServers.length){
          iceCfg={iceServers:[STUN0].concat(d.iceServers)};
          turnOkWeb=d.iceServers.some(function(e){var us=Array.isArray(e.urls)?e.urls:[e.urls];return us.some(function(u){return u&&(u.indexOf("turn:")===0||u.indexOf("turns:")===0);});});
          return;
        }
      }catch(e){/* coba lagi / STUN-only */}
      if(i<attempts)await new Promise(function(res){setTimeout(res,700);});
    }
    if(relayOn())console.log("d2cat: Paksa Relay ON tapi /api/turn gagal diambil — fallback mode all (relay tanpa TURN tidak akan pernah nyambung)");
  })();
  return icePromise;
}
var $=function(id){return document.getElementById(id)};
function setStatus(t){$("status").textContent=t;$("status2").textContent=t}
function wsUrl(){return (location.protocol==="https:"?"wss://":"ws://")+location.host+"/ws"}
function send(o){if(ws&&ws.readyState===1)ws.send(JSON.stringify(o))}
// Normalisasi di klien juga (pertahanan lapis dua): "@Ddfathu2",
// " DDFATHU2 " → "Ddfathu2". Server tetap menormalisasi ulang.
function cleanName(s){return (s||"").trim().replace(/^@+/,"").trim()}
function showTab(chat){
  $("tabChat").classList.toggle("hide",!chat);
  $("tabOnline").classList.toggle("hide",chat);
  $("tabChatBtn").className=chat?"":"grey";
  $("tabOnlineBtn").className=chat?"grey":"";
}
function saveConvs(){ if(me) try{ localStorage.setItem("d2cat-convs-"+me,JSON.stringify(convs)); }catch(e){} }
function loadConvs(){ convs={}; if(me) try{ convs=JSON.parse(localStorage.getItem("d2cat-convs-"+me)||"{}")||{}; }catch(e){ convs={}; } }
function ensureConv(u){ if(!convs[u])convs[u]={msgs:[],unread:0,missed:0}; if(convs[u].missed==null)convs[u].missed=0; return convs[u]; }
// v0.3.9: label entri catatan panggilan (bubble sistem + cuplikan).
function callLogLabel(en){
  var kind=en.mode==="video"?"Panggilan video":"Panggilan suara";
  return en.outcome==="declined"?(kind+" ditolak"):(kind+" tak terjawab");
}
function fmtTimeWeb(ts){
  if(!ts)return "";
  var d=new Date(ts), p=function(n){ return (n<10?"0":"")+n; };
  return p(d.getHours())+":"+p(d.getMinutes());
}
function addToConv(u,entry){
  var c=ensureConv(u); c.msgs.push(entry);
  if(!entry.me && u!==peer)c.unread=(c.unread||0)+1;
  saveConvs(); renderConvs();
  if(u===peer)renderChat();
}
function renderConvs(){
  var box=$("convs"); box.innerHTML="";
  var names=Object.keys(convs).filter(function(u){return convs[u].msgs.length>0;});
  names.sort(function(x,y){
    var lx=convs[x].msgs[convs[x].msgs.length-1].ts||0;
    var ly=convs[y].msgs[convs[y].msgs.length-1].ts||0;
    return ly-lx;
  });
  if(!names.length){ box.innerHTML="<div class='snip'>Belum ada percakapan. Mulai chat baru di atas, atau klik orang di tab Online.</div>"; return; }
  names.forEach(function(u){
    var c=convs[u], last=c.msgs[c.msgs.length-1];
    var b=document.createElement("button");
    var snip=last.deleted?(last.me?"🚫 Kamu menghapus pesan ini":"🚫 Pesan ini telah dihapus")
      :(last.kind==="calllog"?("📞 "+callLogLabel(last))
      :(last.media?(mediaLabel(last.media)+(last.b?" "+last.b:"")):last.b));
    var label="@"+u+(c.unread?" ("+c.unread+" baru)":"")+" — "+((last.me&&last.kind!=="calllog")?"Kamu: ":"")+snip;
    b.textContent=label;
    // v0.3.9: badge panggilan tak terjawab — pil merah 📞+hitung,
    // siklus hidupnya sama seperti unread: naik pas catatan missed
    // masuk, bersih pas percakapan dibuka (openConv).
    if(c.missed>0){
      var mb=document.createElement("span");
      mb.textContent="📞 "+c.missed;
      mb.style.background="#e01e26"; mb.style.color="#fff"; mb.style.borderRadius="10px";
      mb.style.padding="0 7px"; mb.style.fontSize="12px"; mb.style.marginLeft="6px";
      b.appendChild(mb);
    }
    b.onclick=function(){ openConv(u); };
    box.appendChild(b);
  });
}
// v0.3.5: label pendek buat pesan media (dipakai snippet & bubble).
function mediaLabel(m){
  if(!m)return "";
  if(m.kind==="image")return "📷 Foto";
  if(m.kind==="video")return "🎬 Video";
  return "📄 "+(m.name||"File");
}
function fmtSize(n){
  if(!n&&n!==0)return "";
  if(n<1024)return n+" B";
  if(n<1048576)return Math.round(n/102.4)/10+" KB";
  return Math.round(n/104857.6)/10+" MB";
}
// v0.3.6: bubble media TIDAK boleh bergantung pada media.url yang
// kebetulan tersimpan di entry. URL bertanda tangan cuma berumur
// 24 jam dan entry tersimpan bisa kehilangan URL-nya (mis. tersimpan
// oleh instance halaman lama pas transisi deploy) — gejalanya bubble
// teks kosong "@nama: " padahal pesannya foto. Sekarang: render
// dikunci ke media.id; URL hilang → minta yang SEGAR ke server
// (/api/file-url, auth token sesi) lalu render ulang; URL basi
// (img/video error pas dimuat) → mint ulang sekali. Selama URL
// belum ada, bubble menampilkan TILE media — tidak pernah jatuh ke
// bubble teks kosong.
var mediaResolving={}, mediaMintFailed={};
function resolveMediaUrl(en,el){
  var id=en.media&&en.media.id; if(!id)return;
  if(mediaResolving[id])return; mediaResolving[id]=true;
  var tok=null; try{ tok=localStorage.getItem("d2cat-token"); }catch(e){}
  fetch("/api/file-url/"+id,{headers:tok?{Authorization:"Bearer "+tok}:{}})
    .then(function(r){ return r.json(); })
    .then(function(d){
      delete mediaResolving[id];
      if(d&&d.ok&&d.url){
        en.media.url=d.url; saveConvs();
        if(el) el.src=d.url;
        if(peer)renderChat();
      } else { mediaMintFailed[id]=true; }
    })
    .catch(function(){ delete mediaResolving[id]; mediaMintFailed[id]=true; });
}
function renderChat(){
  var box=$("chat"); box.innerHTML="";
  if(!peer)return;
  ensureConv(peer).msgs.forEach(function(en){
    var d=document.createElement("div"); d.className="msg"+(en.me?" me":"");
    // v0.3.7: pesan yang sudah dihapus (oleh pengirim, buat semua
    // orang) tampil sebagai placeholder WA — bukan bubble kosong,
    // bukan media. Menu tekan-lama tidak dipasang di placeholder.
    if(en.deleted){
      var ds=document.createElement("span"); ds.textContent=en.me?"🚫 Kamu menghapus pesan ini":"🚫 Pesan ini telah dihapus";
      ds.style.fontStyle="italic"; ds.style.color="#8696a0";
      d.appendChild(ds); box.appendChild(d); return;
    }
    // v0.3.9: entri catatan panggilan = bubble SISTEM di tengah:
    // ikon telepon merah + label + jam. Bukan pesan chat — tidak
    // ada menu tekan-lama / centang / edit / hapus di sini.
    if(en.kind==="calllog"){
      d.style.textAlign="center";
      var sp=document.createElement("span");
      sp.textContent="📞 "+callLogLabel(en)+" • "+fmtTimeWeb(en.ts);
      sp.style.color="#ff7b72"; sp.style.background="#1f2c34";
      sp.style.padding="5px 10px"; sp.style.borderRadius="10px"; sp.style.fontSize="13px";
      d.appendChild(sp); box.appendChild(d); return;
    }
    if(en.media&&en.media.id){
      // v0.3.5/v0.3.6: bubble media — URL-nya bertanda tangan dari
      // server (tag <img>/<video> tidak bisa pasang header auth).
      var m=en.media;
      if(m.url){
        if(m.kind==="image"){
          var im=document.createElement("img"); im.src=m.url; im.style.maxWidth="220px"; im.style.borderRadius="8px";
          im.onerror=function(){ if(!im._retried){ im._retried=true; resolveMediaUrl(en,im); } };
          d.appendChild(im);
        } else if(m.kind==="video"){
          var vd=document.createElement("video"); vd.src=m.url; vd.controls=true; vd.style.maxWidth="240px"; vd.style.borderRadius="8px";
          vd.onerror=function(){ if(!vd._retried){ vd._retried=true; resolveMediaUrl(en,vd); } };
          d.appendChild(vd);
        } else {
          var a=document.createElement("a"); a.href=m.url; a.textContent=mediaLabel(m)+" ("+fmtSize(m.size)+")"; a.style.color="#7fd4ff";
          d.appendChild(a);
        }
      } else {
        var tile=document.createElement("span"); tile.textContent=mediaLabel(m)+" ("+fmtSize(m.size)+")";
        d.appendChild(tile);
        if(!mediaMintFailed[m.id]) resolveMediaUrl(en);
      }
      if(en.b){ var cap=document.createElement("div"); cap.textContent=en.b; cap.style.marginTop="4px"; d.appendChild(cap); }
    } else {
      var s=document.createElement("span"); s.textContent=(en.me?"":("@"+en.f+": "))+en.b;
      d.appendChild(s);
    }
    // v0.3.7: penanda "diedit" kecil di bawah isi bubble.
    if(en.edited){
      var ed=document.createElement("div"); ed.textContent="diedit";
      ed.style.color="#8696a0"; ed.style.fontSize="11px"; ed.style.marginTop="2px";
      d.appendChild(ed);
    }
    // v0.3.7: menu aksi pesan — klik kanan (contextmenu) ATAU
    // tekan-lama (sentuh ~550ms) membuka menu Salin/Edit/Hapus.
    var lpTimer=null;
    d.oncontextmenu=function(ev){ if(ev&&ev.preventDefault)ev.preventDefault(); openMsgMenu(peer,en); return false; };
    d.ontouchstart=function(){ lpTimer=setTimeout(function(){ lpTimer=null; openMsgMenu(peer,en); },550); };
    d.ontouchend=function(){ if(lpTimer){ clearTimeout(lpTimer); lpTimer=null; } };
    d.ontouchmove=function(){ if(lpTimer){ clearTimeout(lpTimer); lpTimer=null; } };
    box.appendChild(d);
  });
  box.scrollTop=1e9;
}
// ---------- menu aksi pesan (v0.3.7): Salin / Edit / Hapus ----------
// Semantik WA: Salin buat semua pesan; Hapus pesan SENDIRI =
// "untuk semua orang" (placeholder lokal + relay chat-delete ke
// peer); Hapus pesan PEER = cuma hilang dari perangkat ini; Edit
// cuma pesan sendiri (teks / keterangan media), relay chat-edit.
var menuEntry=null, menuConv=null;
function openMsgMenu(conv,entry){
  menuConv=conv; menuEntry=entry;
  $("mEdit").style.display=entry.me?"":"none";
  $("msgMenu").classList.remove("hide");
}
function closeMsgMenu(){ menuEntry=null; menuConv=null; $("msgMenu").classList.add("hide"); }
function msgCopyText(en){
  if(en.b)return en.b;
  if(en.media)return en.media.name||mediaLabel(en.media);
  return "";
}
function doMsgCopy(){
  var en=menuEntry; closeMsgMenu();
  if(!en)return;
  var t=msgCopyText(en);
  try{
    if(typeof navigator!=="undefined"&&navigator.clipboard&&navigator.clipboard.writeText){
      var p=navigator.clipboard.writeText(t);
      if(p&&p.catch)p.catch(function(){});
      setStatus("📋 Disalin"); return;
    }
  }catch(e){}
  try{
    var ta=document.createElement("textarea"); ta.value=t;
    if(document.body&&document.body.appendChild){ document.body.appendChild(ta); ta.select(); }
    if(document.execCommand)document.execCommand("copy");
    if(document.body&&document.body.removeChild)document.body.removeChild(ta);
  }catch(e){}
  setStatus("📋 Disalin");
}
function doMsgDelete(){
  var en=menuEntry, conv=menuConv; closeMsgMenu();
  if(!en||!conv)return;
  if(en.me){
    en.deleted=true; en.b=""; en.media=null;
    if(en.id)send({type:"chat-delete",to:conv,id:en.id});
  } else {
    var c=ensureConv(conv);
    var i=c.msgs.indexOf(en); if(i>=0)c.msgs.splice(i,1);
  }
  saveConvs(); renderConvs(); if(peer===conv)renderChat();
}
function doMsgEdit(){
  var en=menuEntry, conv=menuConv; closeMsgMenu();
  if(!en||!conv||!en.me||en.deleted)return;
  var nv=prompt("Edit pesan:",en.b||"");
  if(nv==null)return;
  nv=String(nv);
  if(!nv.trim())return;
  en.b=nv; en.edited=true;
  if(en.id)send({type:"chat-edit",to:conv,id:en.id,body:nv});
  saveConvs(); renderConvs(); if(peer===conv)renderChat();
}
function openConv(u){
  peer=u; ensureConv(u); convs[u].unread=0; convs[u].missed=0; saveConvs();
  $("chatTitle").textContent="Chat sama @"+u;
  showTab(true); renderConvs(); renderChat();
}
// Sambung ulang OTOMATIS pakai token sesi. Dulu onclose cuma nulis
// "Koneksi putus." — halaman yang soketnya dipangkas server pas tab
// dibekukan (background) tidak pernah pulih sendiri, jadi chat yang
// masuk antrean offline tidak pernah tampil sampai reload manual.
var reconnectMs=1000, reconnectTimer=null, pingInt=null;
function scheduleReconnect(){
  var tok=localStorage.getItem("d2cat-token");
  if(!tok||reconnectTimer)return;
  setStatus("Koneksi putus — menyambung ulang...");
  reconnectTimer=setTimeout(function(){
    reconnectTimer=null;
    if(ws&&ws.readyState===1)return;
    connect(function(){ send({type:"auth",token:localStorage.getItem("d2cat-token")}); });
  },reconnectMs);
  reconnectMs=Math.min(15000,reconnectMs*2);
}
function connect(afterOpen){
  if(pingInt){ clearInterval(pingInt); pingInt=null; }
  ws=new WebSocket(wsUrl());
  ws.onopen=function(){ if(afterOpen)afterOpen(); };
  ws.onmessage=function(ev){ onMsg(JSON.parse(ev.data)); };
  ws.onclose=function(){ setStatus("Koneksi putus."); scheduleReconnect(); };
  pingInt=setInterval(function(){ send({type:"ping"}); },25000);
}
function onMsg(m){
  if(m.type==="auth-ok"){
    reconnectMs=1000;
    me=m.username; if(m.token)localStorage.setItem("d2cat-token",m.token);
    localStorage.setItem("d2cat-user",me);
    $("authBox").classList.add("hide"); $("appBox").classList.remove("hide");
    setStatus("Login sebagai @"+me);
    loadConvs(); showTab(true); renderConvs(); renderChat();
    // v0.3.13: minta izin Notification SEKALI, non-blocking —
    // auth-ok selalu datang sesudah gestur klik login/daftar,
    // jadi prompt-nya sah dan tidak mengagetkan.
    if("Notification" in window&&Notification.permission==="default"){
      try{ var np=Notification.requestPermission(); if(np&&np.catch)np.catch(function(){}); }catch(e){}
    }
  }
  if(m.type==="auth-error"||m.type==="error"||m.type==="notice"){ setStatus("⚠️ "+(m.error||"")); }
  if(m.type==="users") renderUsers(m.list);
  if(m.type==="user-exists-result"){
    var want=pendingNew; pendingNew=null;
    if(!m.exists){ alert("Nama @"+(m.to||want||"")+" belum terdaftar"); }
    else { openConv(m.username||m.to||want); }
  }
  if(m.type==="call-ok"){ if(m.to){ peer=m.to; openConv(m.to); } startMedia(); }
  if(m.type==="call-failed"){
    ringbackStopWeb("call-failed");
    if(m.reason==="not_registered") alert("Nama @"+(m.to||"")+" belum terdaftar");
    else if(m.reason==="offline") alert("@"+(m.to||"")+" sedang tidak online");
    else alert("Panggilan gagal");
    setStatus("Panggilan ke @"+(m.to||"")+" tidak jadi");
  }
  if(m.type==="ringing"){ setStatus("Berdering…"); }
  if(m.type==="chat"){ maybeAlertChatWeb(m); addToConv(m.from,{f:m.from,b:m.body,me:false,ts:m.ts||Date.now(),media:m.media||null,id:m.id||null}); }
  if(m.type==="call-log"){
    // v0.3.9: catatan panggilan dari Hub — disimpan sebagai entri
    // ber-kind "calllog" di percakapan pihak seberang (persisten,
    // dirender sebagai bubble sistem). "missed" menaikkan penghitung
    // missed percakapan itu (badge 📞 di daftar) kecuali lagi dibuka;
    // "declined" buat penelepon tidak menaikkan apa-apa.
    var cl=ensureConv(m.from);
    cl.msgs.push({f:m.from,b:"",me:m.outcome==="declined",ts:m.ts||Date.now(),kind:"calllog",mode:m.mode||"voice",outcome:m.outcome||"missed"});
    if(m.outcome!=="declined"&&peer!==m.from)cl.missed=(cl.missed||0)+1;
    saveConvs(); renderConvs(); if(peer===m.from)renderChat();
  }
  if(m.type==="chat-delete"){
    // v0.3.7: pengirim menghapus pesannya buat semua orang →
    // bubble di sini jadi placeholder "🚫 Pesan ini telah dihapus".
    var cd=convs[m.from];
    if(cd){ var de=cd.msgs.find(function(x){ return !x.me&&x.id&&x.id===m.id; });
      if(de){ de.deleted=true; de.b=""; de.media=null; saveConvs(); renderConvs(); if(peer===m.from)renderChat(); } }
  }
  if(m.type==="chat-edit"){
    // v0.3.7: pengirim mengedit pesannya → perbarui di tempat +
    // penanda "diedit" (body juga = keterangan media).
    var ce=convs[m.from];
    if(ce){ var ee=ce.msgs.find(function(x){ return !x.me&&x.id&&x.id===m.id; });
      if(ee){ ee.b=m.body||""; ee.edited=true; saveConvs(); renderConvs(); if(peer===m.from)renderChat(); } }
  }
  if(m.type==="call-offer"){
    // Offer di tengah panggilan yang hidup = ICE restart dari peer,
    // BUKAN panggilan baru: jawab sebagai renegosiasi, jangan tampilkan
    // UI incoming lagi.
    if(pc&&pc.connectionState&&pc.connectionState!=="closed") renegotiate(m.from,m.payload);
    else incoming(m.from,m.payload);
  }
  if(m.type==="call-answer") onAnswer(m.payload);
  if(m.type==="ice") onIce(m.payload);
  if(m.type==="hangup"){
    // Hangup yang "from"-nya AKUN SENDIRI = artefak server pas socket
    // utama sendiri putus/diganti (Hub mengabari socket lain milik
    // user yang sama) — peer tidak menutup apa pun. Abaikan.
    if(m.from&&me&&String(m.from).toLowerCase()===String(me).toLowerCase()){
      setStatus("Socket utama sendiri sempat putus — panggilan tetap jalan");
    } else { endCall(false); ringtoneStopWeb(); $("incoming").classList.add("hide"); }
  }
}
function renderUsers(list){
  var box=$("users"); box.innerHTML="";
  list.forEach(function(u){
    if(u===me)return;
    var b=document.createElement("button"); b.textContent="@"+u;
    b.onclick=function(){ openConv(u); };
    box.appendChild(b);
  });
}
function authTab(daftar){
  $("formMasuk").classList.toggle("hide",daftar);
  $("formDaftar").classList.toggle("hide",!daftar);
  $("tabMasuk").className=daftar?"grey":"";
  $("tabDaftar").className=daftar?"":"grey";
}
$("tabMasuk").onclick=function(){ authTab(false); };
$("tabDaftar").onclick=function(){ authTab(true); };
$("bReg").onclick=function(){ connect(function(){ send({type:"register",username:$("fUser").value,email:$("fEmail").value,password:$("fPw2").value}); }); };
$("bLogin").onclick=function(){ connect(function(){ send({type:"login",id:$("fId").value,password:$("fPw").value}); }); };
$("bOut").onclick=function(){ localStorage.removeItem("d2cat-token"); location.reload(); };
$("tabChatBtn").onclick=function(){ showTab(true); };
$("tabOnlineBtn").onclick=function(){ showTab(false); };
$("bNew").onclick=function(){
  var name=cleanName($("fNew").value);
  if(!name)return alert("Ketik username dulu");
  pendingNew=name;
  send({type:"user-exists",to:name});
};
// v0.3.7: pesan keluar web sekarang membawa id juga (sama seperti
// APK) — id inilah kunci hapus/edit buat semua orang.
var msgSeq=0;
function newMsgId(){ return "w"+Date.now().toString(36)+"-"+(++msgSeq); }
$("bSend").onclick=function(){
  var v=$("fMsg").value; if(!v||!peer)return;
  var mid=newMsgId();
  send({type:"chat",to:peer,body:v,id:mid}); addToConv(peer,{f:me,b:v,me:true,ts:Date.now(),id:mid}); $("fMsg").value="";
};
// v0.3.5: kirim lampiran (foto/video/file apa pun) — file di-upload
// DULUAN ke KV lewat /api/upload, baru frame chat dikirim membawa
// media:{...} (server me-rute/mengantre/meng-ack persis chat teks).
function kindOf(file){
  var t=(file&&file.type)||"";
  if(t.indexOf("image/")===0)return "image";
  if(t.indexOf("video/")===0)return "video";
  return "file";
}
async function sendFile(file,caption){
  if(!file||!peer)return;
  if(file.size>16*1024*1024){ alert("File kegedean (maks 16 MB)"); return; }
  caption=(caption||"").trim();
  setStatus("Mengupload "+(file.name||"file")+"…");
  try{
    var tok=localStorage.getItem("d2cat-token");
    var r=await fetch("/api/upload",{method:"POST",headers:{Authorization:"Bearer "+tok,"Content-Type":file.type||"application/octet-stream","X-Media-Kind":kindOf(file),"X-File-Name":encodeURIComponent(file.name||"")},body:file});
    var d=await r.json();
    if(!d||!d.ok){ alert("Upload gagal: "+((d&&d.error)||("HTTP "+r.status))); setStatus("Upload gagal"); return; }
    var media={id:d.id,kind:d.kind,mime:d.mime,size:d.size,name:file.name||"",url:d.url};
    // v0.3.6: keterangan ikut di body frame — server me-rute,
    // mengantre (offline), dan mengantarnya bareng media persis
    // seperti teks biasa; bubble menampilkannya di bawah media.
    // v0.3.7: frame + entry membawa id (kunci hapus/edit).
    var mid=newMsgId();
    send({type:"chat",to:peer,body:caption,id:mid,media:{id:d.id,kind:d.kind,mime:d.mime,size:d.size,name:file.name||""}});
    addToConv(peer,{f:me,b:caption,me:true,ts:Date.now(),media:media,id:mid});
    setStatus("Terkirim: "+(file.name||"file"));
  }catch(e){ alert("Upload gagal: "+e.message); setStatus("Upload gagal"); }
}
// v0.3.6: DUA tombol lampiran — 📷 Foto (picker khusus foto/video)
// dan 📎 File (picker semua file). Foto/video dari tombol mana pun
// lewat pratinjau + kolom keterangan dulu; file umum langsung kirim.
var capFile=null, capObjUrl=null;
function showCapPreview(file){
  capFile=file;
  var prev=$("capPrev"); prev.innerHTML="";
  try{
    capObjUrl=URL.createObjectURL(file);
    var k=kindOf(file), el;
    if(k==="image"){ el=document.createElement("img"); }
    else { el=document.createElement("video"); el.controls=true; }
    el.src=capObjUrl; el.style.maxWidth="220px"; el.style.borderRadius="8px";
    prev.appendChild(el);
  }catch(e){
    var t=document.createElement("div"); t.textContent=mediaLabel({kind:kindOf(file),name:file.name})+" — "+(file.name||"");
    prev.appendChild(t);
  }
  $("fCap").value="";
  $("capBox").classList.remove("hide");
}
function hideCapPreview(){
  capFile=null;
  if(capObjUrl){ try{ URL.revokeObjectURL(capObjUrl); }catch(e){} capObjUrl=null; }
  $("capBox").classList.add("hide");
}
function onPicked(file){
  if(!file)return;
  var k=kindOf(file);
  if(k==="image"||k==="video") showCapPreview(file);
  else sendFile(file,"");
}
if($("bCapSend"))$("bCapSend").onclick=function(){ var f=capFile; var cap=$("fCap").value; hideCapPreview(); if(f)sendFile(f,cap); };
if($("bCapCancel"))$("bCapCancel").onclick=function(){ hideCapPreview(); };
if($("bFoto"))$("bFoto").onclick=function(){ var f=$("fFoto"); if(f&&f.click)f.click(); };
if($("fFoto"))$("fFoto").onchange=function(){ var f=$("fFoto"); var file=f&&f.files&&f.files[0]; try{ f.value=""; }catch(e){} if(file)onPicked(file); };
if($("bAttach"))$("bAttach").onclick=function(){ var f=$("fFile"); if(f&&f.click)f.click(); };
if($("fFile"))$("fFile").onchange=function(){ var f=$("fFile"); var file=f&&f.files&&f.files[0]; try{ f.value=""; }catch(e){} if(file)onPicked(file); };
if($("fRelay")){
  // v0.3.7: SAKLAR geser (bukan centang lagi) — jalur abu pas OFF,
  // hijau WA pas ON, kenop putihnya pindah kiri/kanan. Setting-nya
  // TIDAK berubah: localStorage "d2cat-relay" = "1"/"0" persis
  // seperti sebelumnya, nilai lama terbawa apa adanya.
  var paintRelay=function(){
    var on=relayOn(), sw=$("fRelay"), kb=$("fRelayKnob");
    if(!sw)return;
    try{ sw.setAttribute("aria-checked",on?"true":"false"); }catch(e){}
    sw.style.background=on?"#00a884":"#374248";
    if(kb)kb.style.left=on?"23px":"3px";
  };
  paintRelay();
  $("fRelay").onclick=function(){
    try{ localStorage.setItem("d2cat-relay",relayOn()?"0":"1"); }catch(e){}
    paintRelay();
  };
}
var discTimer=null, restartN=0;
// v0.3.13 (cermin call.html): mode EFEKTIF PC yang sedang hidup
// (diisi newPc dari config yang benar-benar dipakai) — nentuin
// ambang restart dini: relay 4 dtk, langsung 8 dtk.
var pcRelayModeWeb=false;
// v0.3.5: saklar "Paksa Relay (TCP)" — pas ON, PC dibangun
// dengan iceTransportPolicy:"relay" (lewati kandidat host/srflx
// yang mati di jalur tanpa UDP; langsung pakai relay TCP/TLS).
function relayOn(){ try{ return localStorage.getItem("d2cat-relay")==="1"; }catch(e){ return false; } }
// v0.3.11: saring ketat TCP (cermin filterStrictTcp di call.html
// APK) — pertahankan turns: (TLS) atau turn: transport=tcp; turn:
// lain = UDP → buang + hitung; stun: → buang. Return
// {list, dropped, hasTurn}.
function strictTcpFilter(list){
  var dropped=0,out=[];
  (list||[]).forEach(function(e){
    if(!e||e.urls==null)return;
    var wasArr=Array.isArray(e.urls);
    var us=wasArr?e.urls:[e.urls];
    var kept=[];
    us.forEach(function(u){
      if(!u)return;
      if(u.indexOf("turns:")===0)kept.push(u);
      else if(u.indexOf("turn:")===0){
        if(u.indexOf("transport=tcp")>=0)kept.push(u); else dropped++;
      }
    });
    if(kept.length){
      var c={}; for(var k in e)c[k]=e[k];
      c.urls=wasArr?kept:kept[0];
      out.push(c);
    }
  });
  return {list:out,dropped:dropped,hasTurn:out.length>0};
}
function pcCfg(){
  var c={iceServers:iceCfg.iceServers};
  // v0.3.8: relay HANYA bila TURN benar-benar terambil (turnOkWeb).
  // v0.3.11: saklar ON → daftar DISARING ke TURN tcp/tls saja di
  // sini (pcCfg dipanggil per panggilan — filter selalu segar
  // ngikutin saklar; ensureIce tetap menyimpan daftar penuh buat
  // mode OFF). TURN tcp/tls habis tersaring → JANGAN paksa relay:
  // jatuh ke daftar penuh + policy all, sama seperti fallback
  // gagal ambil.
  if(relayOn()&&turnOkWeb){
    var f=strictTcpFilter(iceCfg.iceServers);
    if(f.hasTurn){
      c.iceServers=f.list;
      c.iceTransportPolicy="relay";
      console.log("[d2cat] mode TCP ketat: "+f.dropped+" entri TURN UDP dibuang — PC cuma dapat TURN tcp/tls");
    }
  }
  return c;
}
// v0.3.5 (A4): catat pasangan kandidat yang MENANG pas ICE nyambung
// (best-effort — getStats gagal tidak boleh mengganggu panggilan).
function logPair(){
  try{
    if(!pc||typeof pc.getStats!=="function")return;
    pc.getStats().then(function(rep){
      var pair=null;
      rep.forEach(function(s){ if(s.type==="candidate-pair"&&(s.state==="succeeded"||s.selected||s.nominated))pair=s; });
      if(!pair)return;
      var lt="?",rt="?",pr="?",la="",ra="";
      rep.forEach(function(s){
        if(s.id===pair.localCandidateId){ lt=s.candidateType||"?"; pr=s.protocol||pr; la=(s.address||s.ip||"?")+":"+(s.port||"?"); }
        if(s.id===pair.remoteCandidateId){ rt=s.candidateType||"?"; ra=(s.address||s.ip||"?")+":"+(s.port||"?"); }
      });
      var line="ICE nyambung via "+lt+"@"+la+"/"+rt+"@"+ra+" ("+pr+")";
      if(typeof console!=="undefined"&&console.log)console.log("[d2cat] "+line);
      setStatus(line);
    }).catch(function(){});
  }catch(e){}
}
// v0.3.9: visibilitas kandidat (cermin call.html APK) — console.log.
// Sampai v0.3.8 sisi web tidak mencatat kandidat/state ICE sama
// sekali, jadi panggilan web yang macet di "checking" tidak
// menyisakan bukti apa pun.
var candNWeb=0, candKindsWeb={}, checkDumpWeb=false;
function candInfoWeb(c){
  var parts=String((c&&c.candidate)||"").split(/\s+/);
  var typ="?", ti=parts.indexOf("typ");
  if(ti>=0&&parts[ti+1])typ=parts[ti+1];
  return {typ:typ,proto:(parts[2]||"?").toLowerCase(),addr:parts[4]||"?",port:parts[5]||"?"};
}
function logPairStatesWeb(why){
  try{
    if(!pc||typeof pc.getStats!=="function")return;
    pc.getStats().then(function(rep){
      var cands={};
      rep.forEach(function(s){ if(s.type==="local-candidate"||s.type==="remote-candidate")cands[s.id]=(s.candidateType||"?")+"/"+(s.protocol||"?"); });
      var n=0;
      rep.forEach(function(s){
        if(s.type!=="candidate-pair")return;
        n++;
        console.log("[d2cat] pasangan ["+why+"]: "+(cands[s.localCandidateId]||"?")+" ↔ "+(cands[s.remoteCandidateId]||"?")+" state="+s.state+(s.nominated?" nominated":""));
      });
      if(!n)console.log("[d2cat] pasangan ["+why+"]: TIDAK ADA candidate-pair di getStats");
    }).catch(function(){});
  }catch(e){}
}
// v0.3.10 (cermin call.html): baris statistik MEDIA tiap 5 dtk —
// byte audio keluar/masuk dari getStats + keadaan track remote +
// elemen audio, ke console.log. Format sama persis dengan APK:
// MEDIA aud out=<B>B in=<B>B | rtrack=<live|muted|?> | aEl=<playing|paused>/<on|muted>
// v0.3.12 (cermin call.html): ikatan elemen audio jadi mandiri —
// bindRemoteAudioWeb satu pintu pengikatan; healRemoteBindingWeb
// memverifikasi track elemen vs track receiver aktif pas
// connected + tiap tick (stack yang menukar track receiver tanpa
// ontrack ulang bikin elemen megang track mati sementara stats
// receiver tetap hijau — kasus bisu-relay HP 2026-12-09 13:07).
// Baris MEDIA melaporkan track TERIKAT + level audio:
// MEDIA aud out=<B>B(lvl <x.xx>) in=<B>B(lvl <x.xx>) | rtrack=<live|muted|ended|none>#<id6> | aEl=<playing|paused>/<on|muted>
function bindRemoteAudioWeb(tr,why,fallbackStream){
  var aEl=$("aRemote");
  if(!aEl||!tr)return;
  try{ aEl.muted=false; aEl.volume=1; }catch(err){}
  aEl.srcObject=(typeof MediaStream!=="undefined")?new MediaStream([tr]):(fallbackStream||null);
  try{
    tr.onunmute=function(){
      console.log("[d2cat] track remote UNMUTE #"+String(tr.id||"?").slice(0,6));
      var p=null; try{ p=aEl.play(); }catch(e){}
      if(p&&p.catch)p.catch(function(){});
    };
  }catch(e){}
  var pr=null;
  try{ pr=aEl.play(); }catch(err){ console.log("[d2cat] aRemote.play() MELEMPAR: "+(err.message||err)); }
  if(pr&&pr.then)pr.then(function(){ console.log("[d2cat] aRemote.play() OK"); }).catch(function(err){ console.log("[d2cat] aRemote.play() GAGAL: "+(err.message||err)); });
  if(why)console.log("[d2cat] aRemote terikat ke track #"+String(tr.id||"?").slice(0,6)+" ("+why+")");
}
function boundAudioTrackWeb(){
  try{
    var el=$("aRemote");
    var so=el?el.srcObject:null;
    if(so&&so.getAudioTracks){ var ts=so.getAudioTracks(); if(ts&&ts.length)return ts[0]; }
  }catch(e){}
  return null;
}
function receiverAudioTrackWeb(){
  try{
    if(!pc||!pc.getReceivers)return null;
    var rcvs=pc.getReceivers();
    for(var i=0;i<rcvs.length;i++){ if(rcvs[i].track&&rcvs[i].track.kind==="audio")return rcvs[i].track; }
  }catch(e){}
  return null;
}
function healRemoteBindingWeb(why){
  if(!pc)return false;
  var rt=receiverAudioTrackWeb();
  if(!rt)return false;
  var bt=boundAudioTrackWeb();
  if(bt&&bt.id===rt.id&&bt.readyState!=="ended")return false;
  console.log("[d2cat] aRemote REBIND ("+why+"): track elemen "+(bt?("#"+String(bt.id||"?").slice(0,6)+"/"+bt.readyState):"KOSONG")+
    " bukan track receiver aktif #"+String(rt.id||"?").slice(0,6)+" — ikat ulang ke receiver");
  bindRemoteAudioWeb(rt,"rebind-"+why);
  return true;
}
function fmtLvlWeb(v){ return (v==null||typeof v!=="number"||isNaN(v))?"?":v.toFixed(2); }
var mediaIntWeb=null;
function mediaStatsTickWeb(){
  if(!pc||typeof pc.getStats!=="function")return;
  healRemoteBindingWeb("tick");
  pc.getStats().then(function(rep){
    var ao=0, ai=0, ol=null, il=null;
    rep.forEach(function(s){
      var k=s.kind||s.mediaType;
      if(k!=="audio")return;
      if(s.type==="outbound-rtp"){ ao+=s.bytesSent||0; if(ol==null&&typeof s.audioLevel==="number")ol=s.audioLevel; }
      else if(s.type==="inbound-rtp"){ ai+=s.bytesReceived||0; if(typeof s.audioLevel==="number")il=s.audioLevel; }
      else if(s.type==="media-source"&&typeof s.audioLevel==="number")ol=s.audioLevel;
    });
    var bt=boundAudioTrackWeb();
    var bs=!bt?"none":(bt.readyState==="ended"?"ended":(bt.muted?"muted":"live"));
    var bid=bt?String(bt.id||"?").slice(0,6):"------";
    var el=$("aRemote");
    var es=el?((el.paused?"paused":"playing")+"/"+(el.muted?"muted":"on")):"?";
    console.log("[d2cat] MEDIA aud out="+ao+"B(lvl "+fmtLvlWeb(ol)+") in="+ai+"B(lvl "+fmtLvlWeb(il)+") | rtrack="+bs+"#"+bid+" | aEl="+es);
  }).catch(function(){});
}
function startMediaStatsWeb(){ if(!mediaIntWeb)mediaIntWeb=setInterval(mediaStatsTickWeb,5000); }
function stopMediaStatsWeb(){ if(mediaIntWeb){ clearInterval(mediaIntWeb); mediaIntWeb=null; } }
function newPc(){
  var usedCfg=pcCfg();
  pcRelayModeWeb=usedCfg.iceTransportPolicy==="relay";
  pc=new RTCPeerConnection(usedCfg); pendingIce=[]; restartN=0;
  candNWeb=0; candKindsWeb={}; checkDumpWeb=false;
  if(discTimer){ clearTimeout(discTimer); discTimer=null; }
  pc.onicecandidate=function(e){
    if(e.candidate){
      var ci=candInfoWeb(e.candidate), k=ci.typ+"/"+ci.proto;
      candNWeb++; candKindsWeb[k]=(candKindsWeb[k]||0)+1;
      console.log("[d2cat] kandidat lokal: "+k+" "+ci.addr+":"+ci.port);
      send({type:"ice",to:peer,payload:{candidate:e.candidate.toJSON()}});
    } else {
      var rk=Object.keys(candKindsWeb).map(function(k){ return k+"="+candKindsWeb[k]; }).join(", ");
      console.log("[d2cat] penggalian kandidat lokal SELESAI: total "+candNWeb+(rk?" — "+rk:" — KOSONG"));
    }
  };
  pc.onicecandidateerror=function(e){ console.log("[d2cat] ICE candidate ERROR: url="+(e.url||"?")+" kode="+e.errorCode+" "+(e.errorText||"")); };
  pc.oniceconnectionstatechange=function(){ console.log("[d2cat] iceConnectionState: "+pc.iceConnectionState); };
  // v0.3.10 (cermin call.html): audio remote → elemen <audio>
  // aRemote + play() eksplisit tercatat; video → vRemote.
  pc.ontrack=function(e){
    var tr=e.track;
    console.log("[d2cat] ontrack: kind="+(tr&&tr.kind));
    if(tr&&tr.kind==="audio"){
      // v0.3.12: lewat helper ikatan yang sama dengan jalur
      // penyembuhan (cermin call.html).
      bindRemoteAudioWeb(tr,"ontrack",e.streams&&e.streams[0]);
    } else {
      $("vRemote").srcObject=(typeof MediaStream!=="undefined")?new MediaStream([tr]):(e.streams&&e.streams[0]);
    }
  };
  startMediaStatsWeb();
  // v0.3.4: JANGAN bunuh panggilan di "disconnected" pertama — state
  // itu sering pulih sendiri, dan versi lama menutup panggilan sehat
  // cuma gara-gara kedip ICE sesaat. Sekarang: disconnected → tunggu
  // 5 dtk → ICE restart; failed → ICE restart langsung; maksimal 3x,
  // sesudah itu baru menyerah.
  pc.onconnectionstatechange=function(){
    if(!pc)return;
    var st=pc.connectionState;
    if(st==="connected"){
      restartN=0;
      if(discTimer){ clearTimeout(discTimer); discTimer=null; }
      ringbackStopWeb("connected");
      logPair();
      // v0.3.12: verifikasi ikatan elemen audio pas connected.
      healRemoteBindingWeb("connected");
    } else if(st==="connecting"){
      // v0.3.9: dump pasangan sekali kalau 10 dtk belum nyambung,
      // PLUS restart DINI (cermin call.html — repro VPS:
      // percobaan ICE pertama berbobot TURN selalu mati di failed
      // ±15-18 dtk; restart selalu menyambung ±5 dtk sesudahnya).
      // v0.3.13: ambang restart dini ngikutin mode PC — relay
      // (pcRelayModeWeb) 4 dtk, langsung tetap 8 dtk; percobaan
      // pertama mode relay tidak pernah selesai alami (vonis
      // S6/S7/S8), jadi menunggu lebih lama cuma membuang waktu.
      if(!checkDumpWeb){
        checkDumpWeb=true;
        var pcRef=pc;
        var earlyMsW=pcRelayModeWeb?4000:8000;
        var earlySecW=earlyMsW/1000;
        setTimeout(function(){
          if(pc===pcRef&&pc.connectionState==="connecting"){
            console.log("[d2cat] ICE masih BELUM nyambung 10 dtk sesudah connecting — dump pasangan:");
            logPairStatesWeb("checking>10s");
          }
        },10000);
        setTimeout(function(){
          if(pc===pcRef&&pc.connectionState==="connecting"){
            console.log("[d2cat] ICE belum nyambung "+earlySecW+" dtk sesudah connecting — ICE RESTART DINI ("+(pcRelayModeWeb?"relay":"langsung")+", ambang "+earlySecW+" dtk)");
            iceRestart(pcRelayModeWeb?"checking>4s-dini":"checking>8s-dini");
          }
        },earlyMsW);
      }
    } else if(st==="disconnected"){
      if(!discTimer) discTimer=setTimeout(function(){ discTimer=null; iceRestart("disconnected"); },5000);
    } else if(st==="failed"){
      if(discTimer){ clearTimeout(discTimer); discTimer=null; }
      logPairStatesWeb("failed");
      iceRestart("failed");
    }
  };
}
function iceRestart(why){
  if(!pc||!peer)return;
  if(restartN>=3){ setStatus("Media gagal total — panggilan berakhir"); endCall(false); return; }
  restartN++;
  setStatus("Media tersendat — menyambung ulang ("+restartN+"/3)…");
  pc.createOffer({iceRestart:true})
  .then(function(o){ return pc.setLocalDescription(o); })
  .then(function(){ send({type:"call-offer",to:peer,payload:{sdp:pc.localDescription.toJSON(),mode:pendingMode,restart:true}}); })
  .catch(function(){});
}
function renegotiate(from,payload){
  if(!pc||!payload||!payload.sdp)return;
  pc.setRemoteDescription(new RTCSessionDescription(payload.sdp))
  .then(function(){ flushIce(); return pc.createAnswer(); })
  .then(function(a){ return pc.setLocalDescription(a); })
  .then(function(){ send({type:"call-answer",to:from,payload:{sdp:pc.localDescription.toJSON()}}); setStatus("Media menyambung ulang…"); })
  .catch(function(){});
}
function getMedia(video){
  return navigator.mediaDevices.getUserMedia({audio:true,video:video?{facingMode:"user"}:false})
  .then(function(st){ localStream=st; $("vLocal").srcObject=st; st.getTracks().forEach(function(t){ pc.addTrack(t,st); }); });
}
// ---- v0.3.13: SUARA — meow (pesan + dering) & ringback ----
// Meow disintesis WebAudio (tanpa file): f0 meluncur 620→960→420
// Hz + vibrato 11 Hz + harmonik segitiga, envelope 0,8 dtk —
// bentuk yang sama dengan aset meow.wav di APK.
var meowCtxWeb=null;
function meowCtxGet(){
  var AC=window.AudioContext||window.webkitAudioContext;
  if(!AC)return null;
  if(!meowCtxWeb){ try{ meowCtxWeb=new AC(); }catch(e){ return null; } }
  if(meowCtxWeb.resume){ try{ meowCtxWeb.resume(); }catch(e){} }
  return meowCtxWeb;
}
function playMeowWeb(){
  var ctx=meowCtxGet(); if(!ctx)return;
  try{
    var t0=ctx.currentTime+0.01, dur=0.8;
    var pts=[[0,620],[0.10,820],[0.25,960],[0.45,900],[0.65,640],[0.8,420]];
    var o=ctx.createOscillator(); o.type="sine";
    var o2=ctx.createOscillator(); o2.type="triangle";
    o.frequency.setValueAtTime(pts[0][1],t0);
    o2.frequency.setValueAtTime(pts[0][1]*2,t0);
    for(var i=1;i<pts.length;i++){
      o.frequency.exponentialRampToValueAtTime(pts[i][1],t0+pts[i][0]);
      o2.frequency.exponentialRampToValueAtTime(pts[i][1]*2,t0+pts[i][0]);
    }
    var lfo=ctx.createOscillator(); lfo.frequency.value=11;
    var lfoG=ctx.createGain(); lfoG.gain.value=14;
    lfo.connect(lfoG); lfoG.connect(o.frequency);
    var g=ctx.createGain();
    g.gain.setValueAtTime(0,t0);
    g.gain.linearRampToValueAtTime(0.22,t0+0.07);
    g.gain.setValueAtTime(0.22,t0+0.55);
    g.gain.linearRampToValueAtTime(0,t0+dur);
    var g2=ctx.createGain(); g2.gain.value=0.35;
    o.connect(g); o2.connect(g2); g2.connect(g); g.connect(ctx.destination);
    o.start(t0); o2.start(t0); lfo.start(t0);
    o.stop(t0+dur+0.05); o2.stop(t0+dur+0.05); lfo.stop(t0+dur+0.05);
  }catch(e){}
}
// Ringtone panggilan masuk: meow berulang tiap 2 dtk (meow 0,8
// dtk + jeda 1,2 dtk) selama kotak incoming tampil. Best-effort
// di bawah aturan autoplay: AudioContext bisa ke-suspend sampai
// ada gestur user — resume dicoba tiap putaran.
var ringIntWeb=null;
function ringtoneStartWeb(){
  if(ringIntWeb)return;
  playMeowWeb();
  ringIntWeb=setInterval(playMeowWeb,2000);
}
function ringtoneStopWeb(){
  if(ringIntWeb){ clearInterval(ringIntWeb); ringIntWeb=null; }
}
// Ringback "tuuut tuut" buat PENELPON: 425 Hz, 1 dtk bunyi /
// 2 dtk diam, dari offer terkirim sampai connected. Berhenti di
// connected, endCall, dan call-failed — tidak pernah menimpa
// audio media.
var rbCtxWeb=null, rbOscWeb=null, rbGainWeb=null, rbTimerWeb=null;
function ringbackStartWeb(){
  if(rbCtxWeb)return;
  try{
    var AC=window.AudioContext||window.webkitAudioContext;
    if(!AC)return;
    rbCtxWeb=new AC();
    if(rbCtxWeb.resume){ try{ rbCtxWeb.resume(); }catch(e){} }
    rbOscWeb=rbCtxWeb.createOscillator();
    rbOscWeb.type="sine";
    rbOscWeb.frequency.value=425;
    rbGainWeb=rbCtxWeb.createGain();
    rbGainWeb.gain.value=0;
    rbOscWeb.connect(rbGainWeb);
    rbGainWeb.connect(rbCtxWeb.destination);
    rbOscWeb.start();
    var on=false;
    var tick=function(){
      if(!rbCtxWeb)return;
      on=!on;
      try{ rbGainWeb.gain.setTargetAtTime(on?0.1:0,rbCtxWeb.currentTime,0.03); }catch(e){}
      rbTimerWeb=setTimeout(tick,on?1000:2000);
    };
    tick();
    console.log("[d2cat] ringback tuuut-tuut MULAI (425 Hz, 1/2 dtk)");
  }catch(e){ rbCtxWeb=null; rbOscWeb=null; rbGainWeb=null; }
}
function ringbackStopWeb(why){
  if(!rbCtxWeb)return;
  if(rbTimerWeb){ try{ clearTimeout(rbTimerWeb); }catch(e){} rbTimerWeb=null; }
  try{ if(rbOscWeb)rbOscWeb.stop(); }catch(e){}
  try{ rbCtxWeb.close(); }catch(e){}
  rbCtxWeb=null; rbOscWeb=null; rbGainWeb=null;
  console.log("[d2cat] ringback berhenti ("+why+")");
}
// Peringatan pesan masuk (web): percakapan pengirim TIDAK sedang
// dibuka (peer !== from) dan tidak sedang di dalam panggilan →
// tab tersembunyi + izin Notification ada: notifikasi sistem;
// meow diputar best-effort di semua kasus yang lolos (tab
// kelihatan pun bunyi — itu tanda utamanya di web).
function chatSnippetWeb(m){
  if(m.media)return mediaLabel(m.media)+(m.body?" "+m.body:"");
  return m.body||"";
}
function maybeAlertChatWeb(m){
  if(!m.from||(me&&m.from===me))return;
  if(m.from===peer)return;
  if(pc&&pc.connectionState&&pc.connectionState!=="closed")return;
  var hidden=document.hidden||document.visibilityState==="hidden";
  if(hidden&&"Notification" in window&&Notification.permission==="granted"){
    try{ new Notification("💬 @"+m.from,{body:chatSnippetWeb(m),tag:"d2cat-"+m.from}); }catch(e){}
  }
  playMeowWeb();
}
function startCall(video){
  var target=cleanName($("fDial").value)||peer;
  if(!target)return alert("Ketik username dulu, atau pilih dari daftar online");
  // v0.3.10 (cermin APK): blokir nelpon diri sendiri — offer ke
  // akun sendiri memantul balik dan terbaca sebagai restart palsu.
  if(me&&target.toLowerCase()===String(me).toLowerCase())return alert("Nggak bisa nelpon diri sendiri");
  pendingMode=video?"video":"voice";
  setStatus("Memanggil @"+target+"…");
  send({type:"call-start",to:target,mode:pendingMode});
}
function startMedia(){
  var video=pendingMode==="video";
  ensureIce().then(function(){
    newPc();
    return getMedia(video);
  }).then(function(){ return pc.createOffer(); })
  .then(function(o){ return pc.setLocalDescription(o).then(function(){ send({type:"call-offer",to:peer,payload:{sdp:pc.localDescription.toJSON(),mode:pendingMode}}); ringbackStartWeb(); }); })
  .catch(function(e){ alert("Media gagal: "+e.message); });
  $("callBox").classList.remove("hide");
  $("bHang").classList.remove("hide");
}
function incoming(from,payload){
  openConv(from);
  pendingMode=(payload&&payload.mode)||"voice";
  send({type:"ringing",to:from});
  ringtoneStartWeb();
  var box=$("incoming"); box.classList.remove("hide");
  box.innerHTML="";
  var t=document.createElement("span"); t.textContent="📲 @"+from+" nelpon ("+(payload.mode||"voice")+")... ";
  var ok=document.createElement("button"); ok.textContent="Terima";
  var no=document.createElement("button"); no.textContent="Tolak"; no.className="red";
  ok.onclick=function(){
    ringtoneStopWeb();
    box.classList.add("hide");
    ensureIce().then(function(){
      newPc();
      return pc.setRemoteDescription(new RTCSessionDescription(payload.sdp));
    })
    .then(function(){ flushIce(); return getMedia(payload.mode==="video"); })
    .then(function(){ return pc.createAnswer(); })
    .then(function(a){ return pc.setLocalDescription(a).then(function(){ send({type:"call-answer",to:peer,payload:{sdp:pc.localDescription.toJSON()}}); }); })
    .catch(function(e){ alert("Jawab gagal: "+e.message); });
    $("callBox").classList.remove("hide");
    $("bHang").classList.remove("hide");
  };
  no.onclick=function(){ ringtoneStopWeb(); send({type:"hangup",to:from,payload:{reason:"rejected"}}); box.classList.add("hide"); };
  box.appendChild(t); box.appendChild(ok); box.appendChild(no);
}
function onAnswer(payload){
  if(!pc)return;
  pc.setRemoteDescription(new RTCSessionDescription(payload.sdp)).then(flushIce).catch(function(){});
}
function onIce(payload){
  if(!payload||!payload.candidate)return;
  var ci=candInfoWeb(payload.candidate);
  console.log("[d2cat] kandidat remote diterima: "+ci.typ+"/"+ci.proto+" "+ci.addr+":"+ci.port);
  var c=new RTCIceCandidate(payload.candidate);
  if(pc&&pc.remoteDescription)pc.addIceCandidate(c).catch(function(){});
  else pendingIce.push(c);
}
function flushIce(){ pendingIce.forEach(function(c){ pc.addIceCandidate(c).catch(function(){}); }); pendingIce=[]; }
function endCall(notify){
  if(notify)console.log("[d2cat] user menekan Tutup — panggilan diakhiri dari sisi ini");
  if(notify&&peer)send({type:"hangup",to:peer,payload:{reason:"bye"}});
  ringbackStopWeb("panggilan berakhir");
  ringtoneStopWeb();
  stopMediaStatsWeb();
  if(pc){ try{pc.close();}catch(e){} pc=null; }
  if(localStream){ localStream.getTracks().forEach(function(t){ t.stop(); }); localStream=null; }
  $("vRemote").srcObject=null; $("vLocal").srcObject=null;
  $("callBox").classList.add("hide");
  $("bHang").classList.add("hide");
}
if($("mCopy"))$("mCopy").onclick=function(){ doMsgCopy(); };
if($("mEdit"))$("mEdit").onclick=function(){ doMsgEdit(); };
if($("mDel"))$("mDel").onclick=function(){ doMsgDelete(); };
if($("mCancel"))$("mCancel").onclick=function(){ closeMsgMenu(); };
$("bVoice").onclick=function(){ startCall(false); };
$("bVideo").onclick=function(){ startCall(true); };
$("bDialVoice").onclick=function(){ startCall(false); };
$("bDialVideo").onclick=function(){ startCall(true); };
$("bHang").onclick=function(){ endCall(true); };
document.addEventListener("visibilitychange",function(){
  // tab kelihatan lagi → kalau soket masih hidup, minta daftar online
  // TERBARU (renderUsers selalu mengganti total, tidak menumpuk);
  // kalau soket sudah mati (dipangkas pas tab dibekukan), sambung
  // ulang + auth token saat itu juga — antrean offline langsung diantar.
  if(document.hidden)return;
  if(ws&&ws.readyState===1){ send({type:"users"}); }
  else { reconnectMs=1000; scheduleReconnect(); }
});
(function(){
  var tok=localStorage.getItem("d2cat-token");
  if(tok){ connect(function(){ send({type:"auth",token:tok}); }); }
})();
</script></body></html>`;

// ---------------- TURN (Cloudflare Realtime + coturn VPS) -------
// Kredensial Cloudflare di-cache di memori isolate selama umurnya
// masih jauh (TTL mint 1 jam, cache dibuang 5 menit sebelum
// kedaluwarsa). Secret kunci TURN hidup di env Worker
// (TURN_KEY_ID / TURN_API_TOKEN) — TIDAK pernah masuk respons.
// Kredensial coturn (v0.3.5) di-mint LOKAL per request: skema TURN
// REST — username = detik kedaluwarsa, credential =
// base64(HMAC-SHA1(COTURN_SECRET, username)). Secret coturn hidup
// di env Worker (COTURN_SECRET) + config coturn di VPS saja.
// v0.3.9: cache kredensial TURN sekarang PER-USER (Map username →
// entri), bukan satu kredensial global buat semua orang. Awalnya
// ini diduga penyebab kegagalan percobaan ICE pertama di repro
// interop VPS 2026-12-09 (dua endpoint berbagi satu username
// TURN) — sesudah di-deploy dan diuji ulang, percobaan pertama
// TETAP gagal, jadi teori itu GUGUR; cache per-user dipertahankan
// sebagai higienitas saja (kredensial bersama buat semua user
// memang tidak sehat), BUKAN sebagai obat. Obat yang terukur
// efeknya adalah ICE restart DINI di klien (lihat call.html).
const turnCacheByUser = new Map();
const COTURN_TLS_HOST = "turn.vpnku.de5.net";
async function coturnIce(env) {
  if (!env.COTURN_SECRET) return null;
  const exp = Math.floor(Date.now() / 1000) + 3600;
  const user = String(exp);
  const key = await crypto.subtle.importKey(
    "raw", new TextEncoder().encode(env.COTURN_SECRET),
    { name: "HMAC", hash: "SHA-1" }, false, ["sign"]
  );
  const sig = await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(user));
  return {
    urls: [
      // v0.3.8: entri turn:...:3478 (udp+tcp) DIBUANG. Security
      // group VPS tidak membuka 3478/5349 ke publik (terbukti dari
      // probe Worker v0.3.5 — timeout, dan uji alokasi TURN dari
      // VPS 2026-12-09 — timeout), jadi buat klien internet dua URL
      // itu MATI: di mode relay-only keduanya cuma membakar waktu
      // alokasi yang gagal sebelum giliran turns:443 yang hidup.
      // TURNS masuk lewat 443: nginx stream di VPS me-rute SNI
      // turn.vpnku.de5.net ke listener TLS coturn di 5349.
      // Alokasi turns:443 ini terverifikasi OK dari VPS.
      "turns:" + COTURN_TLS_HOST + ":443?transport=tcp",
    ],
    username: user,
    credential: btoa(String.fromCharCode(...new Uint8Array(sig))),
  };
}
async function cloudflareIce(env, username) {
  if (!env.TURN_KEY_ID || !env.TURN_API_TOKEN) return null;
  const now = Date.now();
  const ck = username || "-";
  const cached = turnCacheByUser.get(ck);
  if (cached && cached.exp > now) return cached.ice;
  const g = await fetch(
    "https://rtc.live.cloudflare.com/v1/turn/keys/" + env.TURN_KEY_ID + "/credentials/generate-ice-servers",
    {
      method: "POST",
      headers: { Authorization: "Bearer " + env.TURN_API_TOKEN, "content-type": "application/json" },
      body: JSON.stringify({ ttl: 3600 }),
    }
  );
  if (!g.ok) return null;
  const data = await g.json().catch(() => null);
  if (!data || !Array.isArray(data.iceServers)) return null;
  // v0.3.9: PANGKAS daftar URL TURN Cloudflare. Daftar mentah CF
  // berisi 6 URL; turn.cloudflare.com ter-resolve ke BANYAK IP
  // anycast, jadi Chromium mengalokasi di tiap URL × tiap IP =
  // 22 kandidat relay per sisi (terukur di repro interop VPS
  // 2026-12-09) → 130+ pasangan kandidat (batas Chromium 100).
  // Sisakan 3 URL yang beda jalurnya: udp/3478 (utama), tcp/3478,
  // turns/443 (TLS, paling tahan firewall). Yang dibuang:
  // turns:5349 (TLS port ganjil — kalah guna dari 443), turn:443
  // udp (timeout 2x di probe alokasi VPS v0.3.8), turn:80 tcp
  // (redundan dengan 3478 tcp). Coturn tidak disentuh. (Sesudah
  // dipangkas kandidat relay turun 22 → 14; itu MEMBANTU tapi
  // bukan obat utama — lihat cache per-user di atas.)
  const ice = data.iceServers.map((e) => {
    if (!e || !Array.isArray(e.urls)) return e;
    const urls = e.urls.filter((u) =>
      typeof u === "string" &&
      (!u.includes("turn.cloudflare.com") ||
        (u.startsWith("turn:") && u.includes(":3478")) ||
        (u.startsWith("turns:") && u.includes(":443"))));
    return urls.length ? { ...e, urls } : e;
  });
  turnCacheByUser.set(ck, { ice, exp: now + (3600 - 300) * 1000 });
  if (turnCacheByUser.size > 64) {
    for (const [k, v] of turnCacheByUser) if (v.exp <= now) turnCacheByUser.delete(k);
  }
  return ice;
}
async function turnCreds(req, env) {
  // Token sesi divalidasi ke Accounts — endpoint ini BUKAN publik.
  const user = await sessionUser(req, env);
  if (!user) return jresp({ ok: false, error: "Sesi tidak valid, login lagi" }, 401);
  const ice = [];
  const cf = await cloudflareIce(env, user).catch(() => null);
  if (cf) ice.push(...cf);
  const co = await coturnIce(env).catch(() => null);
  if (co) ice.push(co);
  if (!ice.length) return jresp({ ok: false, error: "turn_unconfigured" }, 503);
  return jresp({ ok: true, iceServers: ice });
}

// ---------------- media: upload & unduh (v0.3.5) -----------------
async function uploadMedia(req, env) {
  if (req.method !== "POST") return jresp({ ok: false, error: "POST only" }, 405);
  const user = await sessionUser(req, env);
  if (!user) return jresp({ ok: false, error: "Sesi tidak valid, login lagi" }, 401);
  if (!env.MEDIA) return jresp({ ok: false, error: "media_unconfigured" }, 503);
  // Body SELALU dibaca habis dulu baru dijawab: menjawab (413) di
  // tengah upload membuat klien kena reset koneksi dan tidak pernah
  // melihat statusnya (terbukti di tes lokal: ECONNRESET). Ukuran
  // dicek dari byte aktual sesudahnya. Sesi sudah divalidasi di
  // atas, jadi body raksasa dari orang luar tidak sampai sini.
  const buf = await req.arrayBuffer();
  if (buf.byteLength === 0) return jresp({ ok: false, error: "Body kosong" }, 400);
  if (buf.byteLength > MEDIA_MAX) return jresp({ ok: false, error: "File kegedean (maks 16 MB)" }, 413);
  const mime = (req.headers.get("content-type") || "application/octet-stream").split(";")[0].trim().slice(0, 100);
  let kind = req.headers.get("x-media-kind") || "";
  if (!["image", "video", "file"].includes(kind)) {
    kind = mime.startsWith("image/") ? "image" : mime.startsWith("video/") ? "video" : "file";
  }
  let name = "";
  try { name = decodeURIComponent(req.headers.get("x-file-name") || ""); } catch (e) { name = ""; }
  name = name.slice(0, 120);
  const id = randHex(16);
  await env.MEDIA.put("f:" + id, buf, {
    metadata: { mime, name, kind, size: buf.byteLength, by: user, ts: Date.now() },
  });
  return jresp({
    ok: true, id, kind, size: buf.byteLength, mime,
    url: await fileUrl(env, id),
  });
}
async function getFile(req, env, url) {
  if (!env.MEDIA) return jresp({ ok: false, error: "media_unconfigured" }, 503);
  const id = url.pathname.slice("/api/file/".length);
  if (!/^[a-f0-9]{16,64}$/.test(id)) return jresp({ ok: false, error: "id salah" }, 400);
  // Dua jalur auth: header Authorization (APK — bisa pasang header)
  // atau token bertanda tangan di query (tag <img>/<video> web).
  let authed = false;
  if (req.headers.get("Authorization")) authed = !!(await sessionUser(req, env));
  if (!authed) authed = await checkFileToken(env, id, url.searchParams.get("t") || "");
  if (!authed) return jresp({ ok: false, error: "Tidak ada akses ke file ini" }, 401);
  const obj = await env.MEDIA.getWithMetadata("f:" + id, { type: "arrayBuffer" });
  if (!obj || !obj.value) return jresp({ ok: false, error: "File tidak ditemukan" }, 404);
  const meta = obj.metadata || {};
  const headers = {
    "content-type": meta.mime || "application/octet-stream",
    "content-length": String(obj.value.byteLength),
    "cache-control": "private, max-age=3600",
  };
  if (meta.kind === "file") {
    // File umum diunduh sebagai attachment dengan nama ASLI.
    const safe = String(meta.name || "file").replace(/["\\\r\n]/g, "_");
    headers["content-disposition"] =
      'attachment; filename="' + safe + '"; filename*=UTF-8\'\'' + encodeURIComponent(meta.name || "file");
  }
  return new Response(obj.value, { headers });
}

// v0.3.6: minta URL unduh bertanda tangan SEGAR buat satu media id.
// Klien web menyimpan entry media di localStorage; URL yang terlanjur
// tersimpan bisa hilang/kedaluwarsa (token cuma 24 jam) dan bubble
// tidak boleh bergantung padanya — halaman menukar id → URL baru di
// sini pakai token sesi (header Authorization), lalu render ulang.
async function fileUrlMint(req, env, url) {
  if (!env.MEDIA) return jresp({ ok: false, error: "media_unconfigured" }, 503);
  const user = await sessionUser(req, env);
  if (!user) return jresp({ ok: false, error: "Sesi tidak valid, login lagi" }, 401);
  const id = url.pathname.slice("/api/file-url/".length);
  if (!/^[a-f0-9]{16,64}$/.test(id)) return jresp({ ok: false, error: "id salah" }, 400);
  // Cek eksistensi lewat getWithMetadata di kunci "f:"+id — pola
  // yang sama seperti getFile (metadata nempel di value KV-nya;
  // KV tidak punya method head()).
  const obj = await env.MEDIA.getWithMetadata("f:" + id, { type: "arrayBuffer" });
  if (!obj || obj.value === null) return jresp({ ok: false, error: "File tidak ditemukan" }, 404);
  return jresp({ ok: true, id, url: await fileUrl(env, id) });
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname === "/api/turn") return turnCreds(req, env);
    if (url.pathname === "/api/upload") return uploadMedia(req, env);
    if (url.pathname.startsWith("/api/file-url/")) return fileUrlMint(req, env, url);
    if (url.pathname.startsWith("/api/file/")) return getFile(req, env, url);
    if (url.pathname === "/") {
      return new Response(PAGE, { headers: { "content-type": "text/html; charset=utf-8" } });
    }
    if (url.pathname === "/ws") {
      const id = env.HUB.idFromName("global");
      return env.HUB.get(id).fetch(req);
    }
    if (url.pathname === "/health") return new Response("ok");
    return new Response("not found", { status: 404 });
  },
};
