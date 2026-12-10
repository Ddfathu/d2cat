// d2cat protocol test — two+ clients over real WebSocket.
// Usage: node proto-test.cjs <wsBaseUrl>   e.g. ws://127.0.0.1:8791 or wss://d2cat.ddfathu5.workers.dev
const WebSocket = require("/home/hatch/workspace/cfwv2ray-fix/test-blank/node_modules/ws");
const BASE = process.argv[2];
if (!BASE) { console.error("usage: node proto-test.cjs <wsBaseUrl>"); process.exit(2); }
const URL = BASE.replace(/\/$/, "") + "/ws";

let failures = 0;
function ok(cond, label, extra) {
  console.log((cond ? "PASS" : "FAIL") + "  " + label + (extra ? "  | " + extra : ""));
  if (!cond) failures++;
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

class Client {
  constructor(name) {
    this.name = name;
    this.inbox = [];
    this.waiters = [];
    const opts = {};
    // Tes lokal Miniflare: perkecil jendela pangkas zombie (server-side).
    // JANGAN pernah diset saat tes LIVE — DO live harus tetap 60 dtk.
    if (process.env.D2CAT_PRUNE_MS) opts.headers = { "x-prune-ms": process.env.D2CAT_PRUNE_MS };
    // Sama: batas dering call-log diperkecil cuma buat tes lokal.
    if (process.env.D2CAT_RING_MS) opts.headers = { ...(opts.headers || {}), "x-ring-ms": process.env.D2CAT_RING_MS };
    this.ws = new WebSocket(URL, opts);
    this.ws.on("message", (d) => {
      let m; try { m = JSON.parse(d.toString()); } catch (e) { return; }
      this.inbox.push(m);
      this.waiters = this.waiters.filter((w) => !w(m));
    });
    this.opened = new Promise((res, rej) => { this.ws.on("open", res); this.ws.on("error", rej); });
  }
  send(o) { this.ws.send(JSON.stringify(o)); }
  waitFor(pred, timeout = 6000, desc = "") {
    const found = this.inbox.find(pred);
    if (found) return Promise.resolve(found);
    return new Promise((res, rej) => {
      const w = (m) => { if (pred(m)) { clearTimeout(t); res(m); return true; } return false; };
      const t = setTimeout(() => rej(new Error(this.name + " timeout waiting " + desc)), timeout);
      this.waiters.push(w);
    });
  }
  async expect(pred, label, desc) {
    try { const m = await this.waitFor(pred, 6000, desc || label); ok(true, label, JSON.stringify(m).slice(0, 140)); return m; }
    catch (e) { ok(false, label, e.message); return null; }
  }
  // expectNew: cuma pesan yang datang SETELAH panggilan ini (inbox lama diabaikan)
  async expectNew(pred, label, desc, timeoutMs) {
    try {
      const m = await new Promise((res, rej) => {
        const w = (mm) => { if (pred(mm)) { clearTimeout(t); res(mm); return true; } return false; };
        const t = setTimeout(() => rej(new Error(this.name + " timeout waiting " + (desc || label))), timeoutMs || 6000);
        this.waiters.push(w);
      });
      ok(true, label, JSON.stringify(m).slice(0, 140)); return m;
    } catch (e) { ok(false, label, e.message); return null; }
  }
  close() { try { this.ws.close(); } catch (e) {} }
}

(async () => {
  const stamp = Date.now().toString(36);
  const A = "andi" + stamp, B = "budi" + stamp, C = "cici" + stamp;

  // --- register A & B ---
  const a = new Client("A"); await a.opened;
  a.send({ type: "register", username: A, email: A + "@test.local", password: "rahasia1" });
  const aAuth = await a.expect((m) => m.type === "auth-ok", "register A -> auth-ok");
  const aToken = aAuth && aAuth.token;
  ok(!!aToken, "register A returns session token");

  const b = new Client("B"); await b.opened;
  b.send({ type: "register", username: B, email: B + "@test.local", password: "rahasia2" });
  const bAuth = await b.expect((m) => m.type === "auth-ok", "register B -> auth-ok");
  const bToken = bAuth && bAuth.token;

  // --- duplicate username (case-insensitive) must be rejected ---
  const d = new Client("D"); await d.opened;
  d.send({ type: "register", username: A.toUpperCase(), email: "lain@test.local", password: "xxxxxx" });
  await d.expect((m) => m.type === "auth-error", "duplicate username (case-insensitive) rejected");
  d.close();

  // --- wrong password login rejected ---
  const e = new Client("E"); await e.opened;
  e.send({ type: "login", id: A, password: "salahpassword" });
  await e.expect((m) => m.type === "auth-error", "login wrong password rejected");
  e.close();

  // --- both see the users list with @usernames ---
  const usersMsg = await a.expect(
    (m) => m.type === "users" && m.list.includes(A) && m.list.includes(B),
    "A sees users list containing A and B"
  );

  // --- chat A -> B routed with from/body ---
  a.send({ type: "chat", to: B, body: "halo dari A" });
  await b.expect(
    (m) => m.type === "chat" && m.from === A && m.body === "halo dari A",
    "chat A->B delivered with correct from/body"
  );
  // chat with @ prefix also works
  b.send({ type: "chat", to: "@" + A, body: "halo balik" });
  await a.expect(
    (m) => m.type === "chat" && m.from === B && m.body === "halo balik",
    "chat B->A with @ prefix delivered"
  );

  // --- signaling relay: offer -> answer -> ice, payloads intact ---
  const offerPayload = { sdp: { type: "offer", sdp: "v=0 o=- 123 0 IN IP4 127.0.0.1" }, mode: "video" };
  a.send({ type: "call-offer", to: B, payload: offerPayload });
  const gotOffer = await b.expect(
    (m) => m.type === "call-offer" && m.from === A && m.payload && m.payload.mode === "video" && m.payload.sdp.sdp.includes("v=0"),
    "call-offer A->B relayed intact"
  );
  const answerPayload = { sdp: { type: "answer", sdp: "v=0 o=- 456 0 IN IP4 127.0.0.1" } };
  b.send({ type: "call-answer", to: A, payload: answerPayload });
  await a.expect(
    (m) => m.type === "call-answer" && m.from === B && m.payload.sdp.sdp.includes("456"),
    "call-answer B->A relayed intact"
  );
  const icePayload = { candidate: { candidate: "candidate:1 1 udp 2113937151 192.168.1.2 54321 typ host", sdpMid: "0", sdpMLineIndex: 0 } };
  a.send({ type: "ice", to: B, payload: icePayload });
  await b.expect(
    (m) => m.type === "ice" && m.from === A && m.payload.candidate.candidate.startsWith("candidate:1"),
    "ice A->B relayed intact"
  );
  b.send({ type: "hangup", to: A, payload: { reason: "bye" } });
  await a.expect((m) => m.type === "hangup" && m.from === B, "hangup B->A relayed");

  // --- session token auth (C registers, disconnects, reconnects with token) ---
  const c1 = new Client("C1"); await c1.opened;
  c1.send({ type: "register", username: C, email: C + "@test.local", password: "rahasia3" });
  const cAuth = await c1.expect((m) => m.type === "auth-ok", "register C -> auth-ok");
  const cToken = cAuth && cAuth.token;
  c1.close();
  await sleep(400);
  const c2 = new Client("C2"); await c2.opened;
  c2.send({ type: "auth", token: cToken });
  await c2.expect((m) => m.type === "auth-ok" && m.username === C, "token auth C -> auth-ok with username");
  // login by email also works
  const f = new Client("F"); await f.opened;
  f.send({ type: "login", id: C + "@test.local", password: "rahasia3" });
  await f.expect((m) => m.type === "auth-ok" && m.username === C, "login by email works");
  f.close(); c2.close();

  // --- v0.2 dial flow: call-start harus membedakan 3 kasus ---
  await sleep(500); // pastikan semua socket C sudah lepas di Hub
  // 1) target BELUM terdaftar -> not_registered
  a.send({ type: "call-start", to: "belumada" + stamp, mode: "voice" });
  await a.expect(
    (m) => m.type === "call-failed" && m.reason === "not_registered" && m.to === "belumada" + stamp,
    "call-start to unregistered -> call-failed/not_registered"
  );
  // 2) target terdaftar tapi OFFLINE (C sudah disconnect semua) -> offline
  a.send({ type: "call-start", to: "@" + C, mode: "voice" });
  await a.expect(
    (m) => m.type === "call-failed" && m.reason === "offline",
    "call-start to registered-but-offline -> call-failed/offline"
  );
  // 3) target ONLINE -> call-ok, lalu ringing dari tujuan sampai ke penelpon,
  //    lalu offer/answer tetap tuntas seperti v0.1
  a.send({ type: "call-start", to: B, mode: "video" });
  await a.expect(
    (m) => m.type === "call-ok" && m.to === B && m.mode === "video",
    "call-start to online user -> call-ok"
  );
  b.send({ type: "ringing", to: A });
  await a.expect(
    (m) => m.type === "ringing" && m.from === B,
    "ringing B->A relayed to caller"
  );
  a.send({ type: "call-offer", to: B, payload: offerPayload });
  await b.expect(
    (m) => m.type === "call-offer" && m.from === A,
    "offer after call-start delivered"
  );
  b.send({ type: "call-answer", to: A, payload: answerPayload });
  await a.expect(
    (m) => m.type === "call-answer" && m.from === B,
    "answer completes dial-flow call"
  );

  // --- v0.3 URGENT: nama campuran kapital = user yang sama di semua jalur ---
  const D = "Ddfathu" + stamp; // kapital di depan — persis kasus laporan user
  const dMix = new Client("DMix"); await dMix.opened;
  dMix.send({ type: "register", username: D, email: D + "@test.local", password: "rahasia4" });
  await dMix.expect(
    (m) => m.type === "auth-ok" && m.username === D,
    "register mixed-case -> auth-ok (nama kanonik utuh)"
  );
  a.send({ type: "user-exists", to: D.toLowerCase() });
  await a.expect(
    (m) => m.type === "user-exists-result" && m.exists === true && m.online === true && m.username === D,
    "user-exists lowercase -> mixed-case user ONLINE"
  );
  a.send({ type: "user-exists", to: D.toUpperCase() });
  await a.expect(
    (m) => m.type === "user-exists-result" && m.exists === true && m.online === true && m.username === D,
    "user-exists UPPERCASE -> mixed-case user ONLINE"
  );
  a.send({ type: "call-start", to: D.toLowerCase(), mode: "voice" });
  await a.expect(
    (m) => m.type === "call-ok" && m.to === D,
    "call-start lowercase -> call-ok ke user mixed-case"
  );
  a.send({ type: "chat", to: D.toLowerCase(), body: "halo huruf kecil" });
  await dMix.expect(
    (m) => m.type === "chat" && m.from === A && m.body === "halo huruf kecil",
    "chat ke alamat lowercase sampai ke user mixed-case (bukan ke antrean offline)"
  );
  dMix.send({ type: "chat", to: A.toUpperCase(), body: "balas dari D" });
  await a.expect(
    (m) => m.type === "chat" && m.from === D && m.body === "balas dari D",
    "chat dari mixed-case ke alamat UPPERCASE sampai"
  );
  // --- socket tutup → klien lain SEGERA dapat daftar TANPA yang pergi ---
  dMix.close();
  await a.expectNew(
    (m) => m.type === "users" && m.list.includes(A) && m.list.includes(B) && !m.list.includes(D),
    "setelah D putus, A menerima users list tanpa D"
  );
  // --- login pakai kapital beda harus bisa (Accounts lookup lowercase) ---
  const dLogin = new Client("DLogin"); await dLogin.opened;
  dLogin.send({ type: "login", id: D.toLowerCase(), password: "rahasia4" });
  await dLogin.expect(
    (m) => m.type === "auth-ok" && m.username === D,
    "login lowercase buat akun mixed-case -> auth-ok nama kanonik"
  );
  dLogin.close();
  await sleep(300);

  // --- v0.3: ALAMAT KOTOR ala user beneran: "@", KAPITAL, spasi ---
  // Cerminan kejadian live 05:35: field dial berisi "@Ddfathu2" —
  // chat/call-start/OFFER harus tetap sampai. Kalau offer nggak
  // sampai, tes ini GAGAL keras (timeout), bukan lolos diam-diam.
  const dOn = new Client("DOn"); await dOn.opened;
  dOn.send({ type: "login", id: " @" + D + " ", password: "rahasia4" });
  await dOn.expect(
    (m) => m.type === "auth-ok" && m.username === D,
    "login id kotor ' @Ddfathu.. ' -> auth-ok (bukan 'Akun tidak ditemukan')"
  );
  a.send({ type: "chat", to: "@" + D, body: "halo pakai @" });
  await dOn.expect(
    (m) => m.type === "chat" && m.from === A && m.body === "halo pakai @",
    "chat ke '@Ddfathu..' sampai"
  );
  a.send({ type: "chat", to: " " + D.toUpperCase() + " ", body: "halo kapital spasi" });
  await dOn.expect(
    (m) => m.type === "chat" && m.from === A && m.body === "halo kapital spasi",
    "chat ke ' DDFATHU.. ' (spasi+kapital) sampai"
  );
  a.send({ type: "call-start", to: "@" + D.toLowerCase(), mode: "voice" });
  await a.expect(
    (m) => m.type === "call-ok" && m.to === D,
    "call-start ke '@ddfathu..' -> call-ok kanonik"
  );
  a.send({ type: "call-offer", to: "@" + D, payload: { mode: "voice", sdp: { type: "offer", sdp: "offer-" + stamp } } });
  await dOn.expect(
    (m) => m.type === "call-offer" && m.from === A && m.payload && m.payload.sdp && m.payload.sdp.sdp === "offer-" + stamp,
    "OFFER ke '@Ddfathu..' BENAR-BENAR sampai ke callee"
  );
  dOn.send({ type: "ringing", to: "@" + A });
  await a.expect(
    (m) => m.type === "ringing" && m.from === D,
    "ringing ke '@andi..' diteruskan ke penelpon"
  );
  dOn.send({ type: "call-answer", to: A.toUpperCase(), payload: { sdp: { type: "answer", sdp: "ans-" + stamp } } });
  await a.expect(
    (m) => m.type === "call-answer" && m.from === D && m.payload && m.payload.sdp && m.payload.sdp.sdp === "ans-" + stamp,
    "call-answer ke 'ANDI..' sampai ke penelpon"
  );
  a.send({ type: "ice", to: " " + D + " ", payload: { candidate: { candidate: "cand-" + stamp } } });
  await dOn.expect(
    (m) => m.type === "ice" && m.from === A && m.payload && m.payload.candidate && m.payload.candidate.candidate === "cand-" + stamp,
    "ice ke ' Ddfathu.. ' sampai"
  );
  dOn.send({ type: "hangup", to: "@" + A, payload: { reason: "bye-" + stamp } });
  await a.expect(
    (m) => m.type === "hangup" && m.from === D && m.payload && m.payload.reason === "bye-" + stamp,
    "hangup ke '@andi..' sampai"
  );
  dOn.close();
  await sleep(300);

  // --- v0.3: user-exists (buat "chat baru") ---
  a.send({ type: "user-exists", to: "@" + B });
  await a.expect(
    (m) => m.type === "user-exists-result" && m.exists === true && m.online === true && m.username === B,
    "user-exists online user -> exists=true online=true"
  );
  a.send({ type: "user-exists", to: C });
  await a.expect(
    (m) => m.type === "user-exists-result" && m.exists === true && m.online === false,
    "user-exists registered-offline -> exists=true online=false"
  );
  a.send({ type: "user-exists", to: "hantu" + stamp });
  await a.expect(
    (m) => m.type === "user-exists-result" && m.exists === false && m.online === false,
    "user-exists unregistered -> exists=false online=false"
  );

  // --- v0.3: pesan offline DISIMPAN lalu diantar pas penerima login ---
  a.send({ type: "chat", to: C, body: "pesan offline 1" });
  a.send({ type: "chat", to: "@" + C, body: "pesan offline 2" });
  await sleep(600); // beri waktu server menyimpan
  const c3 = new Client("C3"); await c3.opened;
  c3.send({ type: "auth", token: cToken });
  await c3.expect((m) => m.type === "auth-ok" && m.username === C, "offline test: C login lagi pakai token");
  const off1 = await c3.expect(
    (m) => m.type === "chat" && m.from === A && m.body === "pesan offline 1" && m.offline === true,
    "offline msg 1 delivered on login (offline:true, from/body benar)"
  );
  const off2 = await c3.expect(
    (m) => m.type === "chat" && m.from === A && m.body === "pesan offline 2" && m.offline === true,
    "offline msg 2 delivered on login"
  );
  if (off1 && off2) {
    const i1 = c3.inbox.indexOf(off1), i2 = c3.inbox.indexOf(off2);
    ok(i1 >= 0 && i2 > i1, "offline messages arrive in send order");
  } else {
    ok(false, "offline messages arrive in send order", "salah satu pesan hilang");
  }
  c3.close();
  await sleep(500);
  // antrean harus sudah terkuras: login lagi TIDAK boleh dapat duplikat
  const c4 = new Client("C4"); await c4.opened;
  c4.send({ type: "auth", token: cToken });
  await c4.expect((m) => m.type === "auth-ok", "offline test: C login ketiga");
  await sleep(900);
  const dup = c4.inbox.filter((m) => m.type === "chat" && m.from === A);
  ok(dup.length === 0, "offline queue drained (no duplicate delivery)", "dup=" + dup.length);
  c4.close();

  // --- v0.3.2: chat-ack — "terkirim" harus FAKTA dari server ---
  // 1) peer HIDUP → ack "delivered" (to = nama kanonik, id digema balik)
  a.send({ type: "chat", to: "@" + B, body: "cek ack delivered", id: "ack-" + stamp + "-1" });
  await a.expect(
    (m) => m.type === "chat-ack" && m.status === "delivered" && m.to === B && m.id === "ack-" + stamp + "-1",
    "chat-ack: peer live -> delivered (to kanonik + id echo)"
  );
  await b.expect(
    (m) => m.type === "chat" && m.from === A && m.body === "cek ack delivered",
    "chat-ack: pesan delivered memang sampai ke peer"
  );
  // 2) peer terdaftar tapi OFFLINE (C sudah putus semua) → ack "queued"
  a.send({ type: "chat", to: C, body: "cek ack queued", id: "ack-" + stamp + "-2" });
  await a.expect(
    (m) => m.type === "chat-ack" && m.status === "queued" && m.to === C && m.id === "ack-" + stamp + "-2",
    "chat-ack: peer offline terdaftar -> queued"
  );
  // 3) nama TIDAK terdaftar → ack "error" + reason not_registered
  a.send({ type: "chat", to: "hantu" + stamp, body: "cek ack error", id: "ack-" + stamp + "-3" });
  await a.expect(
    (m) => m.type === "chat-ack" && m.status === "error" && m.reason === "not_registered" && m.id === "ack-" + stamp + "-3",
    "chat-ack: nama ngawur -> error/not_registered"
  );
  // 4) chat-read relay: B membuka chat A → A menerima chat-read dari B
  b.send({ type: "chat-read", to: A });
  await a.expect(
    (m) => m.type === "chat-read" && m.from === B,
    "chat-read B->A relayed (centang biru)"
  );

  // --- v0.3.5: media (foto/video/file umum) — upload KV + frame chat ---
  // File di-upload DULUAN (POST /api/upload), frame chat membawa
  // media:{id,...}; server me-rute/mengantre/meng-ack persis teks.
  const HTTP = BASE.replace(/^ws/, "http");
  const crypto2 = require("crypto");
  const hash = (buf) => crypto2.createHash("sha256").update(buf).digest("hex");
  async function up(token, bytes, mime, kind, name) {
    return fetch(HTTP + "/api/upload", {
      method: "POST",
      headers: { Authorization: "Bearer " + token, "Content-Type": mime, "X-Media-Kind": kind, "X-File-Name": encodeURIComponent(name || "") },
      body: bytes,
    });
  }
  const noAuth = await up("token-ngawur", Buffer.from("x"), "image/png", "image", "x.png");
  ok(noAuth.status === 401, "media: upload tanpa token valid -> 401", "HTTP " + noAuth.status);
  const big = await up(aToken, Buffer.alloc(16 * 1024 * 1024 + 1, 7), "application/octet-stream", "file", "big.bin");
  ok(big.status === 413, "media: upload >16MB -> 413", "HTTP " + big.status);
  const png = Buffer.concat([Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]), Buffer.from("d2cat-png-" + stamp)]);
  const upPngJ = await (await up(aToken, png, "image/png", "image", "foto.png")).json().catch(() => null);
  ok(!!upPngJ && upPngJ.ok && upPngJ.kind === "image" && upPngJ.size === png.length && /^[a-f0-9]{32}$/.test(upPngJ.id || ""),
    "media: upload PNG -> {id,kind:image,size}", JSON.stringify(upPngJ).slice(0, 120));
  const mp4 = Buffer.concat([Buffer.from([0, 0, 0, 24]), Buffer.from("ftypmp42"), Buffer.from("d2cat-mp4-" + stamp)]);
  const upMp4J = await (await up(aToken, mp4, "video/mp4", "video", "vid.mp4")).json().catch(() => null);
  ok(!!upMp4J && upMp4J.ok && upMp4J.kind === "video", "media: upload MP4 -> {id,kind:video}", JSON.stringify(upMp4J).slice(0, 120));
  const txt = Buffer.from("isi file umum d2cat " + stamp);
  const txtName = "catatan-" + stamp + ".txt";
  const upTxtJ = await (await up(aToken, txt, "text/plain", "file", txtName)).json().catch(() => null);
  ok(!!upTxtJ && upTxtJ.ok && upTxtJ.kind === "file", "media: upload file umum .txt -> {id,kind:file}", JSON.stringify(upTxtJ).slice(0, 120));
  // kirim PNG sebagai chat media A→B (peer hidup): frame + ack delivered
  a.send({ type: "chat", to: B, body: "", id: "media-" + stamp + "-1", media: { id: upPngJ.id, kind: "image", mime: "image/png", size: png.length } });
  const bMedia = await b.expect(
    (m) => m.type === "chat" && m.from === A && m.media && m.media.id === upPngJ.id && m.media.kind === "image" &&
      typeof m.media.url === "string" && m.media.url.includes("/api/file/"),
    "media: B menerima frame chat media (id+kind+url bertanda tangan)"
  );
  await a.expect(
    (m) => m.type === "chat-ack" && m.status === "delivered" && m.id === "media-" + stamp + "-1",
    "media: chat-ack delivered buat pesan media"
  );
  const dl = await fetch(HTTP + (bMedia && bMedia.media && bMedia.media.url));
  const dlBuf = Buffer.from(await dl.arrayBuffer());
  ok(dl.status === 200 && hash(dlBuf) === hash(png) && (dl.headers.get("content-type") || "").includes("image/png"),
    "media: unduh via URL bertanda tangan -> byte identik + content-type", "HTTP " + dl.status + " " + dlBuf.length + "B");
  // file umum: unduh via header auth → byte identik + Content-Disposition nama asli
  const dl2 = await fetch(HTTP + "/api/file/" + upTxtJ.id, { headers: { Authorization: "Bearer " + bToken } });
  const dl2Buf = Buffer.from(await dl2.arrayBuffer());
  const cd = dl2.headers.get("content-disposition") || "";
  ok(dl2.status === 200 && hash(dl2Buf) === hash(txt) && cd.includes(txtName),
    "media: file umum unduh byte identik + Content-Disposition nama asli", cd.slice(0, 90));
  const dl3 = await fetch(HTTP + "/api/file/" + upPngJ.id);
  ok(dl3.status === 401, "media: unduh tanpa auth apa pun -> 401", "HTTP " + dl3.status);
  // media ke peer OFFLINE (C) → ack queued → C login → diterima → unduh identik
  a.send({ type: "chat", to: C, body: "", id: "media-" + stamp + "-2", media: { id: upMp4J.id, kind: "video", mime: "video/mp4", size: mp4.length } });
  await a.expect(
    (m) => m.type === "chat-ack" && m.status === "queued" && m.id === "media-" + stamp + "-2",
    "media: ke peer offline -> ack queued"
  );
  const c5 = new Client("C5"); await c5.opened;
  c5.send({ type: "auth", token: cToken });
  await c5.expect((m) => m.type === "auth-ok" && m.username === C, "media: C login lagi buat terima antrean");
  const cMedia = await c5.expect(
    (m) => m.type === "chat" && m.from === A && m.media && m.media.id === upMp4J.id && m.media.kind === "video",
    "media: C menerima media dari antrean offline (url segar)"
  );
  const dl4 = await fetch(HTTP + (cMedia && cMedia.media && cMedia.media.url));
  const dl4Buf = Buffer.from(await dl4.arrayBuffer());
  ok(dl4.status === 200 && hash(dl4Buf) === hash(mp4), "media: unduh media offline byte identik", "HTTP " + dl4.status);
  c5.close();

  // --- v0.3.6: media + CAPTION (body ikut frame media) ---
  // Keterangan naik di field body yang sama dengan teks — harus
  // selamat lewat routing live DAN antrean offline, bareng media.
  const capText = "keterangan foto " + stamp;
  a.send({ type: "chat", to: B, body: capText, id: "media-" + stamp + "-3", media: { id: upPngJ.id, kind: "image", mime: "image/png", size: png.length, name: "foto.png" } });
  await b.expect(
    (m) => m.type === "chat" && m.from === A && m.body === capText && m.media && m.media.id === upPngJ.id && typeof m.media.url === "string",
    "caption: B menerima media + caption UTUH (live)"
  );
  await a.expect(
    (m) => m.type === "chat-ack" && m.status === "delivered" && m.id === "media-" + stamp + "-3",
    "caption: chat-ack delivered buat media+caption"
  );
  const capOff = "caption offline " + stamp;
  a.send({ type: "chat", to: C, body: capOff, id: "media-" + stamp + "-4", media: { id: upMp4J.id, kind: "video", mime: "video/mp4", size: mp4.length, name: "vid.mp4" } });
  await a.expect(
    (m) => m.type === "chat-ack" && m.status === "queued" && m.id === "media-" + stamp + "-4",
    "caption: media+caption ke peer offline -> ack queued"
  );
  const c6 = new Client("C6"); await c6.opened;
  c6.send({ type: "auth", token: cToken });
  await c6.expect((m) => m.type === "auth-ok" && m.username === C, "caption: C login lagi");
  await c6.expect(
    (m) => m.type === "chat" && m.from === A && m.body === capOff && m.offline === true && m.media && m.media.id === upMp4J.id && typeof m.media.url === "string",
    "caption: media + caption UTUH dari antrean offline"
  );
  c6.close();
  await sleep(300);

  // --- v0.3.6: /api/file-url — mint URL segar dari id ---
  // Halaman web menukar id media → URL baru pas URL tersimpan
  // hilang/kedaluwarsa; bubble tidak boleh bergantung pada URL lama.
  const fu = await fetch(HTTP + "/api/file-url/" + upPngJ.id, { headers: { Authorization: "Bearer " + bToken } });
  const fuJ = await fu.json().catch(() => null);
  ok(fu.status === 200 && !!fuJ && fuJ.ok === true && typeof fuJ.url === "string" && fuJ.url.includes("/api/file/" + upPngJ.id),
    "file-url: token valid -> {ok,url} segar", "HTTP " + fu.status);
  const fuDl = await fetch(HTTP + (fuJ && fuJ.url));
  const fuBuf = Buffer.from(await fuDl.arrayBuffer());
  ok(fuDl.status === 200 && hash(fuBuf) === hash(png), "file-url: URL hasil mint bisa diunduh, byte identik", "HTTP " + fuDl.status);
  const fuNo = await fetch(HTTP + "/api/file-url/" + upPngJ.id);
  ok(fuNo.status === 401, "file-url: tanpa token -> 401", "HTTP " + fuNo.status);
  const fu404 = await fetch(HTTP + "/api/file-url/" + "0".repeat(32), { headers: { Authorization: "Bearer " + bToken } });
  ok(fu404.status === 404, "file-url: id tidak ada -> 404", "HTTP " + fu404.status);

  // --- v0.3.7: aksi pesan — chat-delete / chat-edit ---
  // (a) frame chat yang diantar membawa id pengirim (kunci cocok
  //     hapus/edit di klien peer). (b) chat-edit relay live:
  //     from/id/body utuh. (c) chat-delete relay live: from/id utuh.
  // (d) chat-edit ke pesan yang MASIH mengantre offline → yang
  //     diantar body BARU. (e) chat-delete ke pesan antrean →
  //     pesan TIDAK PERNAH diantar.
  a.send({ type: "chat", to: B, body: "teks sebelum edit", id: "e1-" + stamp });
  const chE = await b.expectNew(
    (m) => m.type === "chat" && m.from === A && m.body === "teks sebelum edit",
    "v0.3.7: B menerima chat ber-id (live)");
  ok(!!chE && chE.id === "e1-" + stamp, "v0.3.7: frame chat membawa id pengirim", JSON.stringify(chE).slice(0, 140));
  a.send({ type: "chat-edit", to: B, id: "e1-" + stamp, body: "teks SESUDAH edit" });
  await b.expectNew(
    (m) => m.type === "chat-edit" && m.from === A && m.id === "e1-" + stamp && m.body === "teks SESUDAH edit",
    "v0.3.7: chat-edit relay live (from/id/body utuh)");
  a.send({ type: "chat", to: B, body: "nanti dihapus", id: "d1-" + stamp });
  await b.expectNew(
    (m) => m.type === "chat" && m.from === A && m.id === "d1-" + stamp,
    "v0.3.7: B menerima chat d1 (live)");
  a.send({ type: "chat-delete", to: B, id: "d1-" + stamp });
  await b.expectNew(
    (m) => m.type === "chat-delete" && m.from === A && m.id === "d1-" + stamp,
    "v0.3.7: chat-delete relay live (from/id utuh)");

  // C sedang offline di titik ini (semua klien C sudah ditutup).
  a.send({ type: "chat", to: C, body: "versi lama", id: "q1-" + stamp });
  await a.expectNew(
    (m) => m.type === "chat-ack" && m.status === "queued" && m.id === "q1-" + stamp,
    "v0.3.7: q1 mengantre buat C (offline)");
  a.send({ type: "chat-edit", to: C, id: "q1-" + stamp, body: "versi BARU hasil edit" });
  a.send({ type: "chat", to: C, body: "ini akan dihapus", id: "q2-" + stamp });
  await a.expectNew(
    (m) => m.type === "chat-ack" && m.status === "queued" && m.id === "q2-" + stamp,
    "v0.3.7: q2 mengantre buat C (offline)");
  a.send({ type: "chat-delete", to: C, id: "q2-" + stamp });
  await sleep(700); // beri server waktu menerapkan bedah antrean
  const c7 = new Client("C7"); await c7.opened;
  c7.send({ type: "auth", token: cToken });
  await c7.expect((m) => m.type === "auth-ok" && m.username === C, "v0.3.7: C login lagi");
  const gotQ1 = await c7.expect(
    (m) => m.type === "chat" && m.from === A && m.id === "q1-" + stamp,
    "v0.3.7: C menerima q1 dari antrean");
  ok(!!gotQ1 && gotQ1.body === "versi BARU hasil edit",
    "v0.3.7: edit offline diterapkan — body yang diantar = hasil edit",
    gotQ1 ? String(gotQ1.body) : "tidak ada");
  await sleep(1500);
  const gotQ2 = c7.inbox.find((m) => m.type === "chat" && m.id === "q2-" + stamp);
  ok(!gotQ2, "v0.3.7: delete offline diterapkan — q2 TIDAK PERNAH diantar");
  c7.close();
  await sleep(300);

  // --- v0.3.9: catatan panggilan tak terjawab / ditolak (call-log) ---
  // Hub mencatat dari urutan frame yang cuma dia lihat utuh.
  {
    const G = "gita" + stamp, H = "hana" + stamp, I = "ivan" + stamp;
    const g = new Client("G"); await g.opened;
    g.send({ type: "register", username: G, email: G + "@test.local", password: "rahasia7" });
    await g.expect((m) => m.type === "auth-ok", "call-log: G register");
    const h = new Client("H"); await h.opened;
    h.send({ type: "register", username: H, email: H + "@test.local", password: "rahasia8" });
    await h.expect((m) => m.type === "auth-ok", "call-log: H register");
    // Keepalive: mode lokal memangkas socket diam >4 dtk sebagai
    // zombie — tes dering-timeout menunggu lebih lama dari itu.
    const keepAlive = setInterval(() => {
      try { g.send({ type: "ping" }); } catch (e) {}
      try { h.send({ type: "ping" }); } catch (e) {}
    }, 1000);
    const offerP = { sdp: { type: "offer", sdp: "v=0 o=- 777 0 IN IP4 127.0.0.1" }, mode: "voice" };
    const answerP = { sdp: { type: "answer", sdp: "v=0 o=- 888 0 IN IP4 127.0.0.1" } };
    const noCallLog = (c, label) =>
      ok(!c.inbox.some((m) => m.type === "call-log"), label);

    // 1) penelepon menyerah pra-jawab → penerima LIVE dapat "missed",
    //    penelepon tidak dapat apa-apa.
    g.send({ type: "call-start", to: H, mode: "voice" });
    await g.expect((m) => m.type === "call-ok" && m.to === H, "call-log: call-start G->H call-ok");
    g.send({ type: "call-offer", to: H, payload: offerP });
    await h.expect((m) => m.type === "call-offer" && m.from === G, "call-log: offer G->H sampai");
    g.send({ type: "hangup", to: H, payload: { reason: "bye" } });
    await h.expectNew(
      (m) => m.type === "call-log" && m.from === G && m.outcome === "missed" && m.mode === "voice" && typeof m.ts === "number",
      "call-log: cancel pra-jawab -> H menerima missed (live)"
    );
    await sleep(700);
    noCallLog(g, "call-log: penelepon yang cancel TIDAK menerima call-log");

    // 2) penerima menolak → penelepon dapat "declined", penerima tidak.
    g.send({ type: "call-offer", to: H, payload: offerP });
    await h.expectNew((m) => m.type === "call-offer" && m.from === G, "call-log: offer kedua G->H sampai");
    h.send({ type: "hangup", to: G, payload: { reason: "rejected" } });
    await g.expectNew(
      (m) => m.type === "call-log" && m.from === H && m.outcome === "declined",
      "call-log: ditolak -> G menerima declined"
    );
    await sleep(700);
    ok(h.inbox.filter((m) => m.type === "call-log").length === 1,
      "call-log: penolak TIDAK menerima call-log baru (tetap 1 = missed tadi)");

    // 3) TERJAWAB lalu hangup → tidak ada catatan di dua sisi.
    g.send({ type: "call-offer", to: H, payload: offerP });
    await h.expectNew((m) => m.type === "call-offer" && m.from === G, "call-log: offer ketiga G->H sampai");
    h.send({ type: "call-answer", to: G, payload: answerP });
    await g.expectNew((m) => m.type === "call-answer" && m.from === H, "call-log: answer H->G sampai");
    g.send({ type: "hangup", to: H, payload: { reason: "bye" } });
    await h.expectNew((m) => m.type === "hangup" && m.from === G, "call-log: hangup pasca-jawab tetap di-relay");
    await sleep(700);
    ok(h.inbox.filter((m) => m.type === "call-log").length === 1,
      "call-log: panggilan TERJAWAB tidak dicatat (H tetap 1)");
    ok(g.inbox.filter((m) => m.type === "call-log").length === 1,
      "call-log: panggilan TERJAWAB tidak dicatat (G tetap 1 = declined tadi)");

    // 4) penerima OFFLINE pas call-start → missed masuk antrean
    //    offline, diantar pas login lagi (flag offline:true).
    const i1 = new Client("I1"); await i1.opened;
    i1.send({ type: "register", username: I, email: I + "@test.local", password: "rahasia9" });
    const iAuth = await i1.expect((m) => m.type === "auth-ok", "call-log: I register");
    const iToken = iAuth && iAuth.token;
    i1.close();
    await sleep(500);
    g.send({ type: "call-start", to: I, mode: "video" });
    await g.expectNew(
      (m) => m.type === "call-failed" && m.reason === "offline",
      "call-log: call-start ke I offline -> call-failed/offline (seperti biasa)"
    );
    const i2 = new Client("I2"); await i2.opened;
    i2.send({ type: "auth", token: iToken });
    await i2.expect((m) => m.type === "auth-ok" && m.username === I, "call-log: I login lagi");
    // expect (scan seluruh inbox), BUKAN expectNew: server mengantar
    // antrean TEPAT sesudah auth-ok dalam giliran yang sama — frame
    // call-log bisa tiba sebelum waiter expectNew sempat terdaftar
    // (balapan harness, terbukti via probe standalone 2026-12-09:
    // server mengantar call-log offline:true dengan benar). I2
    // klien baru, inbox-nya tidak mungkin berisi call-log lama.
    await i2.expect(
      (m) => m.type === "call-log" && m.from === G && m.outcome === "missed" && m.mode === "video" && m.offline === true,
      "call-log: missed buat I diantar dari antrean offline pas login",
      "queued call-log"
    );
    i2.close();

    // 5) dering kedaluwarsa (CUMA lokal — batas dering diperkecil
    //    lewat x-ring-ms): missed buat penerima + hangup timeout.
    if (process.env.D2CAT_TEST_PRUNE === "1") {
      g.send({ type: "call-offer", to: H, payload: offerP });
      await h.expectNew((m) => m.type === "call-offer" && m.from === G, "call-log: offer timeout G->H sampai");
      await h.expectNew(
        (m) => m.type === "call-log" && m.from === G && m.outcome === "missed",
        "call-log: dering > batas -> H menerima missed (timeout)",
        "ring timeout call-log", 12000
      );
      // expect (scan inbox): hangup ring-timeout dikirim server
      // berurutan rapat sesudah call-log missed — balapan waiter
      // expectNew yang sama seperti kasus antrean offline di atas.
      // Predikat reason "ring-timeout" unik di seluruh inbox.
      await h.expect(
        (m) => m.type === "hangup" && m.from === G && m.payload && m.payload.reason === "ring-timeout",
        "call-log: H menerima hangup ring-timeout dari server",
        "ring-timeout hangup H"
      );
      await g.expect(
        (m) => m.type === "hangup" && m.from === H && m.payload && m.payload.reason === "ring-timeout",
        "call-log: G menerima hangup ring-timeout dari server",
        "ring-timeout hangup G"
      );
    } else {
      console.log("SKIP  ring-timeout test (mode live — batas live 35 dtk)");
    }
    clearInterval(keepAlive);
    g.close(); h.close();
    await sleep(300);
  }

  // --- v0.3: pangkas ZOMBIE (cuma lokal Miniflare, jendela diperkecil) ---
  // Klien Z diam total TANPA menutup socket; pengamat B2 rajin ping.
  // Server harus memangkas Z: B2 menerima users list TANPA Z, dan
  // call-start ke Z harus jujur "offline" (bukan not_registered).
  if (process.env.D2CAT_TEST_PRUNE === "1") {
    const Z = "zombie" + stamp;
    const z = new Client("Z"); await z.opened;
    z.send({ type: "register", username: Z, email: Z + "@test.local", password: "rahasiaz" });
    await z.expect((m) => m.type === "auth-ok", "zombie test: Z register");
    const b2 = new Client("B2"); await b2.opened;
    b2.send({ type: "login", id: B, password: "rahasia2" });
    await b2.expect((m) => m.type === "auth-ok" && m.username === B, "zombie test: B login ulang (pengamat)");
    const pingInt = setInterval(() => { try { b2.send({ type: "ping" }); } catch (e) {} }, 700);
    await b2.expectNew(
      (m) => m.type === "users" && m.list.includes(B) && !m.list.includes(Z),
      "zombie: B menerima users list TANPA Z setelah jendela pangkas",
      "prune broadcast", 20000
    );
    b2.send({ type: "call-start", to: Z, mode: "voice" });
    await b2.expect(
      (m) => m.type === "call-failed" && m.reason === "offline",
      "zombie: call-start ke user terpangkas -> offline (jujur)"
    );
    clearInterval(pingInt);
    z.close(); b2.close();
    await sleep(300);
  } else {
    console.log("SKIP  zombie prune test (mode live — jendela live tetap 60 dtk)");
  }

  // --- v0.3.19: NAMA TAMPILAN + kompatibilitas akun format lama ---
  // A dan B di atas terdaftar TANPA field name (persis klien lama):
  // record mereka format lama. Yang dibuktikan di sini:
  // (1) login ulang akun lama tetap jalan, auth-ok name-nya null;
  // (2) akun BARU daftar DENGAN nama → name di auth-ok;
  // (3) frame users membawa peta "names" (yang tanpa nama absen);
  // (4) user-exists-result membawa name — online maupun offline;
  // (5) set-name: frame "profile" ke pengirim + broadcast names
  //     baru + bertahan sesudah login ulang (email & token);
  // (6) akun format lama bisa pasang nama belakangan (Edit Profil);
  // (7) HTTP GET /api/user-exists (cek username langkah daftar APK).
  {
    const N = "nama" + stamp;
    const NAME1 = "Nama Panjang " + stamp;
    const NAME2 = "Ganti Nama " + stamp;
    const HTTP_BASE = BASE.replace(/^ws/, "http");
    // Klien seksi ini RAJIN PING + serba BARU: socket "a" yang asli
    // sudah lama diam (seksi zombie menunggu 20 dtk) dan dalam mode
    // lokal jendela pangkas cuma 4 dtk — alarm menutup socket basi
    // (perilaku server yang BENAR; APK asli juga rajin ping).
    const keepAlive = (c) => setInterval(() => { try { c.send({ type: "ping" }); } catch (e) {} }, 700);

    const bL = new Client("BL"); await bL.opened;
    bL.send({ type: "login", id: B, password: "rahasia2" });
    const bAuth2 = await bL.expect((m) => m.type === "auth-ok", "nama: akun format lama B login ulang");
    ok(bAuth2 && (bAuth2.name === null || bAuth2.name === undefined),
      "nama: auth-ok akun format lama name=null (tampilan jatuh ke username)",
      JSON.stringify(bAuth2));
    bL.close();

    // Pengamat: koneksi BARU buat akun lama A (auth pakai token
    // sesi dari register awal — bukti sesi lama tetap sah).
    const a2 = new Client("A2"); await a2.opened;
    const pingA2 = keepAlive(a2);
    a2.send({ type: "auth", token: aToken });
    const a2Auth = await a2.expect((m) => m.type === "auth-ok" && m.username === A, "nama: A login lagi pakai token lama");
    ok(a2Auth && (a2Auth.name === null || a2Auth.name === undefined),
      "nama: auth token akun format lama name=null", JSON.stringify(a2Auth));

    const n1 = new Client("N1"); await n1.opened;
    const pingN1 = keepAlive(n1);
    n1.send({ type: "register", username: N, email: N + "@test.local", password: "rahasian", name: NAME1 });
    const nAuth = await n1.expect((m) => m.type === "auth-ok", "nama: N daftar dengan nama");
    ok(nAuth && nAuth.name === NAME1, "nama: auth-ok register membawa name", JSON.stringify(nAuth));
    const nToken = nAuth && nAuth.token;
    const nCanon = nAuth && nAuth.username;

    n1.send({ type: "users" });
    const u1 = await n1.expectNew((m) => m.type === "users", "nama: N minta daftar users");
    ok(u1 && u1.names && u1.names[nCanon] === NAME1,
      "nama: users.names memuat nama N", JSON.stringify(u1 && u1.names));
    ok(u1 && !(B in (u1.names || {})), "nama: users.names TIDAK memuat B (akun tanpa nama)");

    a2.send({ type: "user-exists", to: N });
    const ue1 = await a2.expectNew(
      (m) => m.type === "user-exists-result" && m.to === N,
      "nama: A cek user-exists N (online)"
    );
    ok(ue1 && ue1.exists === true && ue1.online === true && ue1.name === NAME1,
      "nama: user-exists-result online membawa name", JSON.stringify(ue1));

    n1.send({ type: "set-name", name: NAME2 });
    const prof = await n1.expectNew((m) => m.type === "profile", "nama: N menerima frame profile");
    ok(prof && prof.name === NAME2, "nama: profile membawa nama baru", JSON.stringify(prof));
    const u2 = await a2.expectNew(
      (m) => m.type === "users" && m.names && Object.values(m.names).includes(NAME2),
      "nama: A menerima broadcast users berisi nama baru N",
      "broadcast names baru", 8000
    );
    ok(!!u2, "nama: broadcast names sesudah set-name sampai ke klien lain");

    n1.close(); clearInterval(pingN1);
    let ue2 = null;
    for (let t = 0; t < 8 && !ue2; t++) {
      a2.send({ type: "user-exists", to: N });
      const r = await a2.expectNew(
        (m) => m.type === "user-exists-result" && m.to === N,
        "nama: poll user-exists N", "ue offline poll", 3000
      );
      if (r && r.online === false) ue2 = r;
      else await sleep(400);
    }
    ok(ue2 && ue2.exists === true && ue2.name === NAME2,
      "nama: user-exists-result offline membawa name dari record Accounts",
      JSON.stringify(ue2));

    const n2 = new Client("N2"); await n2.opened;
    n2.send({ type: "login", id: N + "@test.local", password: "rahasian" });
    const n2Auth = await n2.expect((m) => m.type === "auth-ok", "nama: N login pakai email");
    ok(n2Auth && n2Auth.name === NAME2, "nama: login via email membawa name", JSON.stringify(n2Auth));
    n2.close();

    const n3 = new Client("N3"); await n3.opened;
    n3.send({ type: "auth", token: nToken });
    const n3Auth = await n3.expect((m) => m.type === "auth-ok", "nama: N auth pakai token sesi lama");
    ok(n3Auth && n3Auth.name === NAME2, "nama: auth token membawa name (sesi lama tetap sah)", JSON.stringify(n3Auth));
    n3.close();

    a2.send({ type: "set-name", name: "Si A " + stamp });
    const profA = await a2.expectNew((m) => m.type === "profile", "nama: A (akun lama) set-name");
    ok(profA && profA.name === "Si A " + stamp, "nama: akun format lama bisa pasang nama belakangan", JSON.stringify(profA));
    clearInterval(pingA2);
    a2.close();

    try {
      const r1 = await fetch(HTTP_BASE + "/api/user-exists?u=" + encodeURIComponent(N));
      const d1 = await r1.json();
      ok(d1.ok === true && d1.exists === true && d1.name === NAME2,
        "nama: HTTP /api/user-exists user terdaftar + name", JSON.stringify(d1));
      const r2 = await fetch(HTTP_BASE + "/api/user-exists?u=belumada" + stamp);
      const d2 = await r2.json();
      ok(d2.ok === true && d2.exists === false && d2.name === null,
        "nama: HTTP /api/user-exists user tak dikenal exists=false", JSON.stringify(d2));
    } catch (e) {
      ok(false, "nama: HTTP /api/user-exists error: " + e.message);
    }
  }

  a.close(); b.close();
  await sleep(300);
  console.log(failures === 0 ? "\nALL TESTS PASSED" : "\n" + failures + " TEST(S) FAILED");
  process.exit(failures === 0 ? 0 : 1);
})().catch((e) => { console.error("FATAL", e); process.exit(1); });
