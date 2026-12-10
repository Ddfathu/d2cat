// page-harness.cjs — jalanin SCRIPT ASLI dari dua halaman d2cat:
//   (1) klien web yang disajikan worker.js (const PAGE)
//   (2) call.html di APK (halaman WebRTC di WebView)
// melawan server Miniflare asli, dengan DOM + RTCPeerConnection +
// getUserMedia di-stub. Tujuannya SATU: buktiin di mode VOICE halaman
// beneran minta mic, bikin offer, dan NGIRIM offer-nya (dan answer di
// sisi penerima) — atau temukan di mana voice macet, persis seperti
// yang dilaporkan user (video aman, voice mati).
const fs = require("fs");
const vm = require("vm");
const WebSocket = require("/home/hatch/workspace/cfwv2ray-fix/test-blank/node_modules/ws");

let failures = 0;
function ok(cond, label, extra) {
  console.log((cond ? "PASS" : "FAIL") + "  " + label + (extra ? "  | " + extra : ""));
  if (!cond) failures++;
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, label, timeout = 9000) {
  const t0 = Date.now();
  while (Date.now() - t0 < timeout) {
    const v = fn();
    if (v) return v;
    await sleep(120);
  }
  throw new Error("timeout: " + label);
}

// ---------- stub DOM ----------
function mkEl(tag) {
  const el = {
    tag: tag || "div",
    children: [],
    style: {},
    textContent: "",
    value: "",
    className: "",
    scrollTop: 0,
    onclick: null,
    _innerHTML: "",
    classList: {
      _s: new Set(),
      add(c) { this._s.add(c); },
      remove(c) { this._s.delete(c); },
      toggle(c, force) {
        if (force === undefined) force = !this._s.has(c);
        if (force) this._s.add(c); else this._s.delete(c);
        return force;
      },
      contains(c) { return this._s.has(c); },
    },
    appendChild(ch) { this.children.push(ch); return ch; },
  };
  Object.defineProperty(el, "innerHTML", {
    get() { return this._innerHTML; },
    set(v) { this._innerHTML = v; if (v === "") this.children = []; },
  });
  return el;
}
function mkDocument() {
  const byId = new Map();
  return {
    _byId: byId,
    getElementById(id) {
      if (!byId.has(id)) byId.set(id, mkEl("div#" + id));
      return byId.get(id);
    },
    createElement(tag) { return mkEl(tag); },
    addEventListener() {},
    hidden: false,
  };
}
function mkLocalStorage() {
  const m = new Map();
  return {
    getItem: (k) => (m.has(k) ? m.get(k) : null),
    setItem: (k, v) => m.set(k, String(v)),
    removeItem: (k) => m.delete(k),
  };
}

// ---------- stub WebRTC ----------
let fakeTrackSeq = 1;
function mkRtc(rec) {
  // v0.3.15: perekaman replaceTrack + hook getUserMedia/replaceTrack
  // buat tes balik kamera (seksi 12). Default null/kosong = perilaku
  // lama persis, semua seksi sebelumnya tidak berubah.
  rec.replaceCalls = [];
  rec.gumHook = null;
  rec.replaceHook = null;
  class FakeTrack {
    constructor(kind) {
      this.kind = kind; this.enabled = true;
      this.id = "ft" + fakeTrackSeq++;
      this.readyState = "live"; this.stopped = false;
      this.facingMode = undefined;
    }
    stop() { this.stopped = true; this.readyState = "ended"; }
    getSettings() { return { facingMode: this.facingMode }; }
  }
  class FakeStream {
    constructor(tracks) { this._t = tracks; }
    getTracks() { return this._t; }
    getAudioTracks() { return this._t.filter((t) => t.kind === "audio"); }
    getVideoTracks() { return this._t.filter((t) => t.kind === "video"); }
    addTrack(t) { this._t.push(t); }
    removeTrack(t) { this._t = this._t.filter((x) => x !== t); }
  }
  class FakeDesc {
    constructor(init) { this.type = init && init.type; this.sdp = init && init.sdp; }
    toJSON() { return { type: this.type, sdp: this.sdp }; }
  }
  class FakeCandidate {
    constructor(init) { Object.assign(this, init || {}); }
    toJSON() { return { candidate: this.candidate, sdpMid: this.sdpMid, sdpMLineIndex: this.sdpMLineIndex }; }
  }
  class FakePc {
    constructor(cfg) {
      this.cfg = cfg; this.localDescription = null; this.remoteDescription = null;
      this.connectionState = "new"; this.iceConnectionState = "new"; this.tracks = [];
      this.closedFlag = false;
      rec.pcs.push(this);
    }
    addTrack(t, st) { this.tracks.push(t); }
    getSenders() {
      const self = this;
      return this.tracks.map((t) => ({
        track: t,
        replaceTrack: (nt) => {
          rec.replaceCalls.push({ from: t, to: nt });
          if (rec.replaceHook) { const r = rec.replaceHook(nt, t); if (r) return r; }
          const i = self.tracks.indexOf(t);
          if (i >= 0) self.tracks[i] = nt;
          return Promise.resolve();
        },
      }));
    }
    createOffer(opts) { rec.offers++; rec.offerOpts.push(opts || null); return Promise.resolve(new FakeDesc({ type: "offer", sdp: "fake-offer-sdp" })); }
    createAnswer() { rec.answers++; return Promise.resolve(new FakeDesc({ type: "answer", sdp: "fake-answer-sdp" })); }
    setLocalDescription(d) { this.localDescription = d; return Promise.resolve(); }
    setRemoteDescription(d) { this.remoteDescription = d; return Promise.resolve(); }
    addIceCandidate() { return Promise.resolve(); }
    // v0.3.10: getStats + getReceivers palsu — halaman sekarang
    // membaca stats TIAP 5 dtk (baris MEDIA) dan logSelectedPair
    // membaca candidate-pair. Nilai byte TETAP biar asersi baris
    // MEDIA deterministik.
    getStats() {
      const m = new Map();
      m.set("o1", { id: "o1", type: "outbound-rtp", kind: "audio", bytesSent: 54321 });
      m.set("i1", { id: "i1", type: "inbound-rtp", kind: "audio", bytesReceived: 43210, audioLevel: 0.1 });
      // v0.3.12: level keluar dibaca dari media-source (Chrome),
      // level masuk dari inbound-rtp — nilai TETAP biar baris MEDIA
      // deterministik: out lvl 0.12, in lvl 0.10.
      m.set("m1", { id: "m1", type: "media-source", kind: "audio", audioLevel: 0.12 });
      m.set("cp1", { id: "cp1", type: "candidate-pair", state: "succeeded", nominated: true, localCandidateId: "lc1", remoteCandidateId: "rc1" });
      m.set("lc1", { id: "lc1", type: "local-candidate", candidateType: "relay", protocol: "udp", address: "104.30.136.174", port: 50353 });
      m.set("rc1", { id: "rc1", type: "remote-candidate", candidateType: "relay", protocol: "udp", address: "54.252.228.2", port: 49229 });
      return Promise.resolve(m);
    }
    // v0.3.12: track receiver berbentuk penuh (id/readyState) —
    // baris MEDIA melaporkan track TERIKAT elemen + #id6, dan
    // healRemoteBinding membandingkan id ini dengan ikatan elemen.
    getReceivers() { return [{ track: { kind: "audio", muted: false, readyState: "live", id: "fake12audiotrack" } }]; }
    close() { this.closedFlag = true; }
  }
  const mkStreamFor = (constraints) => {
    const tracks = [];
    if (constraints.audio) tracks.push(new FakeTrack("audio"));
    if (constraints.video) {
      const vt = new FakeTrack("video");
      if (typeof constraints.video === "object" && constraints.video.facingMode) vt.facingMode = constraints.video.facingMode;
      tracks.push(vt);
    }
    return new FakeStream(tracks);
  };
  const gum = (constraints) => {
    rec.gumCalls.push(JSON.parse(JSON.stringify(constraints)));
    if (rec.gumHook) { const r = rec.gumHook(constraints, mkStreamFor); if (r) return r; }
    return Promise.resolve(mkStreamFor(constraints));
  };
  return { FakePc, FakeDesc, FakeCandidate, FakeStream, gum };
}

// ---------- ekstrak script asli ----------
// v0.3.19-fix: ekstrak dari PAGE yang SUDAH DIEVALUASI (persis byte
// yang disajikan Worker ke browser), BUKAN teks mentah template
// literal di worker.js. Versi lama mengiris teks mentah — escape
// template (\s, \) di dalamnya terlihat valid, padahal sesudah
// evaluasi template backslash-nya hilang dan regex banner jadi
// tidak valid → script halaman mati total di browser asli sementara
// harness 259 PASS. Sekarang harness menguji byte yang sama persis
// dengan yang diterima browser.
function extractPageScript() {
  const src = fs.readFileSync("/home/hatch/workspace/wacall/server/worker.js", "utf8");
  const m = src.match(/const PAGE = (`[\s\S]*?`);/);
  if (!m) throw new Error("PAGE tidak ketemu");
  const page = eval(m[1]);
  const i = page.indexOf("<script>");
  const j = page.indexOf("</script>", i);
  if (i < 0 || j < 0) throw new Error("script PAGE tidak ketemu");
  return page.slice(i + "<script>".length, j);
}
function extractCallScript() {
  const src = fs.readFileSync("/home/hatch/workspace/wacall/app/assets/call.html", "utf8");
  const i = src.indexOf("<script>");
  const j = src.indexOf("</script>", i);
  if (i < 0 || j < 0) throw new Error("script call.html tidak ketemu");
  return src.slice(i + "<script>".length, j);
}

// Payload /api/turn PALSU buat stub fetch: bentuknya persis respons
// generate-ice-servers Cloudflare (STUN + TURN udp/tcp + turns 443).
const FAKE_TURN = {
  ok: true,
  iceServers: [
    { urls: ["stun:stun.cloudflare.com:3478", "stun:stun.cloudflare.com:443"] },
    {
      urls: [
        "turn:turn.cloudflare.com:3478?transport=udp",
        "turn:turn.cloudflare.com:3478?transport=tcp",
        "turns:turn.cloudflare.com:5349?transport=tcp",
        "turn:turn.cloudflare.com:443?transport=udp",
        "turn:turn.cloudflare.com:80?transport=tcp",
        "turns:turn.cloudflare.com:443?transport=tcp",
      ],
      username: "fake-user",
      credential: "fake-cred",
    },
  ],
};
function mkFetch(rec) {
  return (url, opts) => {
    rec.fetchUrls.push(String(url));
    return Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve(JSON.parse(JSON.stringify(FAKE_TURN))) });
  };
}
function iceKinds(pc) {
  const s = JSON.stringify((pc && pc.cfg && pc.cfg.iceServers) || []);
  return {
    stun: s.includes("stun:"),
    turnUdp: s.includes("transport=udp"),
    turnTcp: s.includes("transport=tcp"),
    turns443: s.includes("turns:") && s.includes(":443"),
  };
}

// ---------- timer palsu (jam virtual) buat tes ketahanan ----------
function mkFakeTimers() {
  let now = 0, seq = 1;
  const timers = new Map();
  const setTimeoutF = (fn, ms) => { const id = seq++; timers.set(id, { fn, at: now + (ms || 0), interval: 0 }); return id; };
  const setIntervalF = (fn, ms) => { const id = seq++; timers.set(id, { fn, at: now + (ms || 0), interval: ms || 0 }); return id; };
  const clearF = (id) => { timers.delete(id); };
  function advance(ms) {
    const target = now + ms;
    for (;;) {
      let nextId = -1, nextAt = Infinity;
      for (const [id, t] of timers) { if (t.at <= target && t.at < nextAt) { nextAt = t.at; nextId = id; } }
      if (nextId < 0) break;
      const t = timers.get(nextId);
      now = t.at;
      if (t.interval) t.at = now + t.interval; else timers.delete(nextId);
      t.fn();
    }
    now = target;
  }
  return { setTimeout: setTimeoutF, setInterval: setIntervalF, clearTimeout: clearF, clearInterval: clearF, advance };
}

// ---------- stub AudioContext + Notification (v0.3.13) ----------
// Halaman sekarang memakai WebAudio buat ringback (425 Hz),
// meow, dan ringtone, plus Notification API buat pesan masuk.
// Stub ini MEREKAM yang dibuat halaman (konteks, oscillator
// + frekuensinya, notifikasi) biar asersi bisa membuktikan
// bunyi yang benar mulai/berhenti di momen yang benar.
function mkAudio(rec) {
  class FakeOsc {
    constructor() {
      this.type = "";
      this.frequency = {
        value: 0,
        setValueAtTime(v) { this.value = v; },
        linearRampToValueAtTime(v) { this.value = v; },
        exponentialRampToValueAtTime(v) { this.value = v; },
        setValueCurveAtTime() {},
      };
      this.started = false; this.stopped = false;
    }
    connect() {}
    start() { this.started = true; }
    stop() { this.stopped = true; }
  }
  class FakeGainNode {
    constructor() {
      this.gain = {
        value: 0,
        setTargetAtTime(v) { this.value = v; },
        setValueAtTime(v) { this.value = v; },
        linearRampToValueAtTime(v) { this.value = v; },
        exponentialRampToValueAtTime(v) { this.value = v; },
        cancelScheduledValues() {},
      };
    }
    connect() {}
  }
  class FakeAudioContext {
    constructor() { this.state = "running"; this.currentTime = 0; this.destination = {}; rec.audioCtxs.push(this); }
    createOscillator() { const o = new FakeOsc(); rec.oscs.push(o); return o; }
    createGain() { const g = new FakeGainNode(); rec.gains.push(g); return g; }
    resume() { this.state = "running"; return Promise.resolve(); }
    close() { this.state = "closed"; return Promise.resolve(); }
  }
  return FakeAudioContext;
}
function mkNotification(rec) {
  class FakeNotification {
    constructor(title, opts) { rec.notifs.push({ title: String(title), body: (opts && opts.body) || "" }); }
  }
  FakeNotification.permission = "granted";
  FakeNotification.requestPermission = () => Promise.resolve("granted");
  return FakeNotification;
}

// ---------- konteks halaman web (PAGE) ----------
function mkWebPage(host, script) {
  const rec = { gumCalls: [], pcs: [], offers: 0, answers: 0, alerts: [], offerOpts: [], fetchUrls: [], audioCtxs: [], oscs: [], gains: [], notifs: [] };
  const rtc = mkRtc(rec);
  const document = mkDocument();
  const FakeAC = mkAudio(rec);
  const sandbox = {
    document,
    localStorage: mkLocalStorage(),
    location: { protocol: "http:", host },
    alert: (m) => rec.alerts.push(String(m)),
    fetch: mkFetch(rec),
    navigator: { mediaDevices: { getUserMedia: rtc.gum } },
    WebSocket,
    RTCPeerConnection: rtc.FakePc,
    RTCSessionDescription: rtc.FakeDesc,
    RTCIceCandidate: rtc.FakeCandidate,
    // v0.3.12: stub MediaStream (FakeStream) — helper ikatan
    // elemen audio membangun MediaStream dari track receiver.
    MediaStream: rtc.FakeStream,
    // v0.3.13: stub WebAudio + Notification.
    AudioContext: FakeAC,
    webkitAudioContext: FakeAC,
    Notification: mkNotification(rec),
    setTimeout, clearTimeout, setInterval, clearInterval,
    console,
  };
  sandbox.window = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(script, sandbox, { filename: "page-script.js" });
  return { ctx: sandbox, doc: document, rec };
}
async function webRegister(page, username) {
  const $ = (id) => page.doc.getElementById(id);
  $("fUser").value = username;
  $("fEmail").value = username + "@test.local";
  $("fPw2").value = "rahasia123";
  $("bReg").onclick();
  await waitFor(() => page.ctx.me === username, "web register " + username);
}

// ---------- klien node polos (peer buat call.html) ----------
class NodeClient {
  constructor(url) {
    this.inbox = [];
    this.waiters = [];
    this.ws = new WebSocket(url);
    this.ws.on("message", (d) => {
      let m; try { m = JSON.parse(d.toString()); } catch (e) { return; }
      this.inbox.push(m);
      this.waiters = this.waiters.filter((w) => !w(m));
    });
    this.opened = new Promise((res, rej) => { this.ws.on("open", res); this.ws.on("error", rej); });
  }
  send(o) { this.ws.send(JSON.stringify(o)); }
  sendRaw(s) { this.ws.send(s); }
  waitFor(pred, label, timeout = 9000) {
    const found = this.inbox.find(pred);
    if (found) return Promise.resolve(found);
    return new Promise((res, rej) => {
      const w = (m) => { if (pred(m)) { clearTimeout(t); res(m); return true; } return false; };
      const t = setTimeout(() => rej(new Error("timeout: " + label)), timeout);
      this.waiters.push(w);
    });
  }
  close() { try { this.ws.close(); } catch (e) {} }
}

// ---------- konteks call.html ----------
// opts: { fakeTimers:true } → jam virtual (tes ping/reconnect tanpa
// nunggu beneran); { recWs:true } → WebSocket dibungkus perekam frame
// keluar + daftar socket yang pernah dibuat halaman.
function mkCallPage(script, cfgObj, offerStr, host, opts) {
  opts = opts || {};
  const rec = {
    gumCalls: [], pcs: [], offers: 0, answers: 0, alerts: [], logs: [], done: 0, speaker: [],
    offerOpts: [], fetchUrls: [], sockets: [], sentFrames: [], connectedCalls: 0,
    audioCtxs: [], oscs: [], gains: [],
  };
  const rtc = mkRtc(rec);
  const document = mkDocument();
  const FakeAC = mkAudio(rec);
  const bridge = {
    cfg: () => JSON.stringify(cfgObj),
    offer: () => offerStr || "",
    done: () => { rec.done++; },
    setSpeaker: (on) => rec.speaker.push(on),
    // v0.3.13: halaman menembak ini pas connectionState connected
    // (Kotlin menerapkan ulang rute speaker di momen itu).
    connected: () => { rec.connectedCalls++; },
    log: (m) => rec.logs.push(String(m)),
  };
  let WsClass = WebSocket;
  if (opts.recWs) {
    WsClass = class RecWS extends WebSocket {
      constructor(...a) { super(...a); rec.sockets.push(this); }
      send(d) { rec.sentFrames.push(String(d)); super.send(d); }
    };
  }
  const ft = opts.fakeTimers ? mkFakeTimers() : null;
  const sandbox = {
    document,
    D2cat: bridge,
    fetch: mkFetch(rec),
    navigator: { mediaDevices: { getUserMedia: rtc.gum } },
    WebSocket: WsClass,
    RTCPeerConnection: rtc.FakePc,
    RTCSessionDescription: rtc.FakeDesc,
    RTCIceCandidate: rtc.FakeCandidate,
    // v0.3.12: stub MediaStream (FakeStream) — helper ikatan
    // elemen audio membangun MediaStream dari track receiver.
    MediaStream: rtc.FakeStream,
    // v0.3.13: stub WebAudio (ringback call.html).
    AudioContext: FakeAC,
    webkitAudioContext: FakeAC,
    setTimeout: ft ? ft.setTimeout : setTimeout,
    clearTimeout: ft ? ft.clearTimeout : clearTimeout,
    setInterval: ft ? ft.setInterval : setInterval,
    clearInterval: ft ? ft.clearInterval : clearInterval,
    console,
  };
  sandbox.window = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(script, sandbox, { filename: "call-script.js" });
  return { ctx: sandbox, doc: document, rec, timers: ft };
}

(async () => {
  const { Miniflare } = await import("/home/hatch/workspace/cfwv2ray-fix/test-blank/node_modules/miniflare/dist/src/index.js");
  const mf = new Miniflare({
    modules: true,
    script: fs.readFileSync("/home/hatch/workspace/wacall/server/worker.js", "utf8"),
    compatibilityDate: "2025-09-23",
    durableObjects: { HUB: "Hub", ACCOUNTS: "Accounts" },
  kvNamespaces: { MEDIA: "d2cat-media-test" },
    host: "127.0.0.1",
    port: 8792,
  });
  await mf.ready;
  const HOST = "127.0.0.1:8792";
  const WSURL = "ws://" + HOST + "/ws";
  const stamp = Date.now().toString(36);
  const pageScript = extractPageScript();
  const callScript = extractCallScript();

  // ================= (1) KLIEN WEB: voice + video =================
  for (const mode of ["voice", "video"]) {
    const isVideo = mode === "video";
    const A = "webA" + mode + stamp, B = "webB" + mode + stamp;
    const pa = mkWebPage(HOST, pageScript);
    const pb = mkWebPage(HOST, pageScript);
    await webRegister(pa, A);
    await webRegister(pb, B);
    // A memanggil B dari field dial
    pa.doc.getElementById("fDial").value = B;
    pa.doc.getElementById(isVideo ? "bDialVideo" : "bDialVoice").onclick();
    // B harus menerima call-offer → kotak incoming terisi tombol Terima
    const incBox = await waitFor(() => {
      const box = pb.doc.getElementById("incoming");
      return box.children.length >= 3 ? box : null;
    }, "web " + mode + ": B incoming tampil");
    ok(!!incBox, "WEB " + mode + ": offer sampai, UI incoming tampil di B");
    // v0.3.13: ringback di penelpon + ringtone meow di penerima.
    ok(pa.rec.oscs.some((o) => o.frequency.value === 425 && o.started),
      "WEB " + mode + ": ringback 425 Hz bunyi di penelpon selama fase dering");
    ok(pb.rec.oscs.some((o) => o.started && o.frequency.value !== 425),
      "WEB " + mode + ": ringtone meow bunyi di penerima pas incoming tampil");
    const gumA = pa.rec.gumCalls[0] || {};
    ok(gumA.audio === true && (isVideo ? !!gumA.video : gumA.video === false),
      "WEB " + mode + ": getUserMedia penelpon benar", JSON.stringify(gumA));
    ok(pa.rec.offers === 1, "WEB " + mode + ": penelpon membuat offer", "offers=" + pa.rec.offers);
    const kindsA = iceKinds(pa.rec.pcs[0]);
    ok(kindsA.turnUdp && kindsA.turnTcp && kindsA.turns443,
      "WEB " + mode + ": RTCPeerConnection memakai TURN udp+tcp+turns:443 dari /api/turn", JSON.stringify(kindsA));
    ok(pa.rec.fetchUrls.some((u) => u.includes("/api/turn")), "WEB " + mode + ": /api/turn diminta");
    // B menekan Terima
    const btnOk = incBox.children.find((c) => c.textContent === "Terima");
    ok(!!btnOk, "WEB " + mode + ": tombol Terima ada");
    btnOk.onclick();
    await waitFor(() => pa.ctx.pc && pa.ctx.pc.remoteDescription, "web " + mode + ": A menerima answer");
    const gumB = pb.rec.gumCalls[0] || {};
    ok(gumB.audio === true && (isVideo ? !!gumB.video : gumB.video === false),
      "WEB " + mode + ": getUserMedia penerima benar", JSON.stringify(gumB));
    ok(pb.rec.answers === 1, "WEB " + mode + ": penerima membuat + mengirim answer");
    try { pa.ctx.ws.close(); pb.ctx.ws.close(); } catch (e) {}
  }

  // ================= (2) call.html: caller + answerer =================
  for (const mode of ["voice", "video"]) {
    const isVideo = mode === "video";
    // --- caller: halaman yang menelpon, peer = klien node ---
    const calleeName = "nc" + mode + stamp;
    const callerName = "ac" + mode + stamp;
    const callee = new NodeClient(WSURL); await callee.opened;
    callee.send({ type: "register", username: calleeName, email: calleeName + "@test.local", password: "rahasia123" });
    await callee.waitFor((m) => m.type === "auth-ok", "node callee register");
    const callerReg = new NodeClient(WSURL); await callerReg.opened;
    callerReg.send({ type: "register", username: callerName, email: callerName + "@test.local", password: "rahasia123" });
    const callerAuth = await callerReg.waitFor((m) => m.type === "auth-ok", "caller register (ambil token)");
    callerReg.close();
    const cp = mkCallPage(callScript, {
      ws: WSURL, token: callerAuth.token, peer: calleeName, mode, role: "caller",
    }, "", HOST);
    const offerMsg = await callee.waitFor(
      (m) => m.type === "call-offer" && m.from === callerName,
      "call.html caller " + mode + ": offer terkirim ke peer"
    );
    ok(!!offerMsg, "CALL.HTML caller " + mode + ": offer BENAR-BENAR terkirim",
      JSON.stringify(offerMsg.payload || {}).slice(0, 120));
    ok(offerMsg.payload && offerMsg.payload.mode === mode,
      "CALL.HTML caller " + mode + ": payload.mode benar");
    const gumC = cp.rec.gumCalls[0] || {};
    ok(gumC.audio === true && (isVideo ? !!gumC.video : gumC.video === false),
      "CALL.HTML caller " + mode + ": getUserMedia benar", JSON.stringify(gumC));
    ok(cp.rec.offers === 1, "CALL.HTML caller " + mode + ": createOffer terpanggil");
    const kindsC = iceKinds(cp.rec.pcs[0]);
    ok(kindsC.turnUdp && kindsC.turnTcp && kindsC.turns443,
      "CALL.HTML caller " + mode + ": RTCPeerConnection memakai TURN udp+tcp+turns:443 dari /api/turn", JSON.stringify(kindsC));
    ok(cp.rec.fetchUrls.some((u) => u.includes("/api/turn")), "CALL.HTML caller " + mode + ": /api/turn diminta");
    ok(cp.rec.oscs.some((o) => o.frequency.value === 425 && o.started),
      "CALL.HTML caller " + mode + ": ringback 425 Hz mulai sesudah offer terkirim");
    callee.close();

    // --- answerer: halaman yang menerima, offer datang dari bridge ---
    const ansName = "an" + mode + stamp;
    const peerName = "np" + mode + stamp;
    const ansReg = new NodeClient(WSURL); await ansReg.opened;
    ansReg.send({ type: "register", username: ansName, email: ansName + "@test.local", password: "rahasia123" });
    const ansAuth = await ansReg.waitFor((m) => m.type === "auth-ok", "answerer register (ambil token)");
    ansReg.close();
    const peer = new NodeClient(WSURL); await peer.opened;
    peer.send({ type: "register", username: peerName, email: peerName + "@test.local", password: "rahasia123" });
    await peer.waitFor((m) => m.type === "auth-ok", "node peer register");
    const offerPayload = { sdp: { type: "offer", sdp: "v=0 o=- 999 0 IN IP4 127.0.0.1" }, mode };
    const ap = mkCallPage(callScript, {
      ws: WSURL, token: ansAuth.token, peer: peerName, mode, role: "answerer",
    }, JSON.stringify(offerPayload), HOST);
    const ansMsg = await peer.waitFor(
      (m) => m.type === "call-answer" && m.from === ansName,
      "call.html answerer " + mode + ": answer terkirim ke peer"
    );
    ok(!!ansMsg, "CALL.HTML answerer " + mode + ": answer BENAR-BENAR terkirim");
    const gumAn = ap.rec.gumCalls[0] || {};
    ok(gumAn.audio === true && (isVideo ? !!gumAn.video : gumAn.video === false),
      "CALL.HTML answerer " + mode + ": getUserMedia benar", JSON.stringify(gumAn));
    ok(ap.rec.answers === 1, "CALL.HTML answerer " + mode + ": createAnswer terpanggil");
    ok(ap.rec.audioCtxs.length === 0, "CALL.HTML answerer " + mode + ": TIDAK ada ringback di sisi penerima");
    peer.close();
  }

  // ================= (2b) v0.3.16: JEJAK MODE RELAY (paritas v0.3.13) ====
  // Skenario panggilan relay murni direkam sebagai SATU baris JSON
  // deterministik (konfigurasi PC, hitungan offer restart/failover,
  // baris Log kunci, sinyal connected). Baris TRACE-RELAY-JSON ini
  // WAJIB identik byte-per-byte pas harness dijalankan melawan
  // call.html v0.3.13 (repo staging) — bukti mode relay
  // mengeksekusi jalur v0.3.13 persis, bukan sekadar tes hijau.
  // Skenario ini SENGAJA cuma memakai fitur v0.3.13 (panggilan
  // relay + restart dini 4 dtk + connected) biar bisa jalan di
  // kedua versi halaman.
  {
    const calleeName = "trpeer" + stamp;
    const callerName = "trcall" + stamp;
    const callee = new NodeClient(WSURL); await callee.opened;
    callee.send({ type: "register", username: calleeName, email: calleeName + "@test.local", password: "rahasia123" });
    await callee.waitFor((m) => m.type === "auth-ok", "trace: callee register");
    const reg = new NodeClient(WSURL); await reg.opened;
    reg.send({ type: "register", username: callerName, email: callerName + "@test.local", password: "rahasia123" });
    const auth = await reg.waitFor((m) => m.type === "auth-ok", "trace: caller register");
    reg.close();
    const cp = mkCallPage(callScript, {
      ws: WSURL, token: auth.token, peer: calleeName, mode: "voice", role: "caller", relay: true,
    }, "", HOST, { fakeTimers: true, recWs: true });
    const T = cp.timers;
    await callee.waitFor((m) => m.type === "call-offer" && m.from === callerName, "trace: offer awal");
    const pc = cp.rec.pcs[0];
    pc.connectionState = "connecting"; pc.iceConnectionState = "checking";
    pc.onconnectionstatechange();
    T.advance(4001);
    await callee.waitFor(
      (m) => m.type === "call-offer" && m.payload && m.payload.restart === true,
      "trace: restart dini relay");
    pc.connectionState = "connected"; pc.iceConnectionState = "connected";
    pc.onconnectionstatechange();
    await sleep(200);
    const offers = callee.inbox.filter((m) => m.type === "call-offer" && m.from === callerName);
    const trace = {
      pcs: cp.rec.pcs.map((p) => ({ policy: p.cfg.iceTransportPolicy || "all", kinds: iceKinds(p) })),
      offersTotal: offers.length,
      restartOffers: offers.filter((m) => m.payload && m.payload.restart === true && !m.payload.failoverTcp).length,
      failoverOffers: offers.filter((m) => m.payload && m.payload.failoverTcp).length,
      logRestartDini: cp.rec.logs.some((l) => l.includes("ICE RESTART DINI (relay, ambang 4 dtk)")),
      logFailover: cp.rec.logs.some((l) => l.includes("FAILOVER TCP")),
      connectedCalls: cp.rec.connectedCalls,
    };
    console.log("TRACE-RELAY-JSON " + JSON.stringify(trace));
    ok(trace.pcs.length === 1 && trace.failoverOffers === 0 && !trace.logFailover && trace.restartOffers === 1,
      "TRACE-RELAY: mode relay = restart dini di PC yang sama, NOL failover, NOL PC baru");
    callee.close();
  }

  // ================= (3) call.html: KETAHANAN v0.3.4 =================
  // Jam virtual + WebSocket perekam: buktikan (a) socket media putus
  // di tengah panggilan TIDAK membunuh PC dan signaling pulih
  // sendiri, (b) disconnected>5s memicu offer ICE restart dan
  // failed memicu FAILOVER TCP (v0.3.16),
  // (c) socket media mengirim ping ~25 dtk, (d) hangup artefak dari
  // akun sendiri diabaikan, hangup peer beneran mengakhiri panggilan
  // dengan sebab tercatat.
  {
    const calleeName = "rspeer" + stamp;
    const callerName = "rscall" + stamp;
    const callee = new NodeClient(WSURL); await callee.opened;
    callee.send({ type: "register", username: calleeName, email: calleeName + "@test.local", password: "rahasia123" });
    await callee.waitFor((m) => m.type === "auth-ok", "rs callee register");
    const reg = new NodeClient(WSURL); await reg.opened;
    reg.send({ type: "register", username: callerName, email: callerName + "@test.local", password: "rahasia123" });
    const auth = await reg.waitFor((m) => m.type === "auth-ok", "rs caller register");
    reg.close();
    const cp = mkCallPage(callScript, {
      ws: WSURL, token: auth.token, peer: calleeName, mode: "video", role: "caller", me: callerName,
    }, "", HOST, { fakeTimers: true, recWs: true });
    const T = cp.timers;
    const offer1 = await callee.waitFor((m) => m.type === "call-offer" && m.from === callerName, "rs: offer awal");
    ok(!!offer1, "RS: offer awal terkirim");
    const pc = cp.rec.pcs[0];
    ok(!!pc, "RS: RTCPeerConnection terbentuk");
    pc.connectionState = "connected"; pc.iceConnectionState = "connected";
    pc.onconnectionstatechange(); pc.oniceconnectionstatechange();
    // (c) ping
    const pingsBefore = cp.rec.sentFrames.filter((f) => f.includes('"ping"')).length;
    T.advance(26000);
    const pingsAfter = cp.rec.sentFrames.filter((f) => f.includes('"ping"')).length;
    ok(pingsAfter > pingsBefore, "RS: socket media mengirim ping (~25 dtk)", pingsBefore + "→" + pingsAfter);
    // (c2) v0.3.10: baris statistik MEDIA tiap 5 dtk — byte audio
    // keluar/masuk + keadaan track remote + elemen audio, dari
    // getStats FakePc (nilai tetap 54321/43210).
    // v0.3.12: format baru — level audio dari getStats (out 0.12
    // dari media-source, in 0.10 dari inbound-rtp) + track TERIKAT
    // elemen dengan #id6 (FakePc receiver id "fake12audiotrack";
    // heal di tick mengikat elemen ke track itu → live#fake12).
    await sleep(50); // getStats promise harus sempat resolve
    const mediaLines = cp.rec.logs.filter((l) => l.startsWith("MEDIA aud out="));
    ok(mediaLines.length >= 3, "RS: baris MEDIA terbit berkala (tiap 5 dtk)", "jumlah=" + mediaLines.length);
    ok(mediaLines.length > 0 && mediaLines[0].includes("out=54321B(lvl 0.12)") && mediaLines[0].includes("in=43210B(lvl 0.10)")
      && mediaLines[0].includes("rtrack=live#fake12") && mediaLines[0].includes("aEl="),
      "RS: format baris MEDIA lengkap (out/in + lvl + rtrack#id6 + aEl)", mediaLines[0] || "TIDAK ADA");
    ok(cp.rec.logs.some((l) => l.includes("aRemote REBIND")),
      "RS: heal mengikat elemen kosong ke track receiver aktif (REBIND tercatat)");
    // (a) socket media dibunuh di tengah panggilan
    const offersBefore = callee.inbox.filter((m) => m.type === "call-offer").length;
    cp.ctx.ws.terminate();
    await waitFor(() => cp.rec.logs.some((l) => l.includes("media socket TUTUP")), "rs: log socket tutup");
    ok(cp.rec.done === 0 && !pc.closedFlag, "RS: socket media putus TIDAK menutup PC / tidak done()");
    T.advance(1500);
    await waitFor(() => cp.rec.sockets.length >= 2, "rs: socket media kedua dibuat");
    await waitFor(() => cp.rec.logs.some((l) => l.includes("RECONNECT")), "rs: auth-ok reconnect");
    ok(cp.rec.pcs.length === 1, "RS: reconnect signaling TIDAK membuat PC baru");
    await sleep(300);
    ok(callee.inbox.filter((m) => m.type === "call-offer").length === offersBefore,
      "RS: reconnect signaling TIDAK mengirim offer baru (PC tetap hidup)");
    // (b1) disconnected: tenggang 5 dtk dulu
    pc.connectionState = "disconnected"; pc.iceConnectionState = "disconnected";
    pc.onconnectionstatechange(); pc.oniceconnectionstatechange();
    T.advance(4000);
    await sleep(250);
    ok(callee.inbox.filter((m) => m.type === "call-offer").length === offersBefore,
      "RS: disconnected <5 dtk belum memicu restart");
    T.advance(2500);
    const rOffer = await callee.waitFor(
      (m) => m.type === "call-offer" && m.payload && m.payload.restart === true,
      "rs: offer restart sesudah disconnected>5s");
    ok(!!rOffer, "RS: disconnected >5 dtk → offer ICE restart terkirim");
    ok(cp.rec.offerOpts.some((o) => o && o.iceRestart === true), "RS: createOffer memakai {iceRestart:true}");
    callee.send({ type: "call-answer", to: callerName, payload: { sdp: { type: "answer", sdp: "fake-answer-sdp" } } });
    await sleep(300);
    pc.connectionState = "connected"; pc.iceConnectionState = "connected";
    pc.onconnectionstatechange();
    // (b2) failed: v0.3.16 — PC yang mencapai "failed" percobaannya
    // TERBUKTI mati, jadi eskalasinya sekarang FAILOVER TCP (offer
    // ber-flag failoverTcp + PC dibangun ulang ke himpunan
    // TCP-relay), BUKAN restart di PC yang sama. Panggilan sesudah
    // itu hidup di PC ke-2 (pcRs2) — sisa kasus ini memakai dia.
    pc.connectionState = "failed"; pc.iceConnectionState = "failed";
    pc.onconnectionstatechange();
    const rOffer2 = await callee.waitFor(
      (m) => m.type === "call-offer" && m.payload && m.payload.failoverTcp === true,
      "rs: offer failover sesudah failed");
    ok(!!rOffer2, "RS: failed → FAILOVER TCP langsung terkirim (v0.3.16: percobaan mati diganti jalur TCP)");
    ok(cp.rec.pcs.length === 2 && pc.closedFlag === true,
      "RS: failed → PC lama ditutup, PC failover (ke-2) lahir", "pcs=" + cp.rec.pcs.length);
    const pcRs2 = cp.rec.pcs[1];
    pcRs2.connectionState = "connected"; pcRs2.iceConnectionState = "connected";
    pcRs2.onconnectionstatechange();
    // (d) hangup artefak dari akun sendiri (Hub mengabari socket media
    // pas socket utama akun yang sama putus) — TIDAK boleh membunuh.
    const selfSock = new NodeClient(WSURL); await selfSock.opened;
    selfSock.send({ type: "auth", token: auth.token });
    await selfSock.waitFor((m) => m.type === "auth-ok", "rs: self socket auth");
    selfSock.send({ type: "hangup", to: callerName, payload: { reason: "peer-offline" } });
    await waitFor(() => cp.rec.logs.some((l) => l.includes("AKUN SENDIRI diabaikan")), "rs: log self-hangup diabaikan");
    ok(cp.rec.done === 0 && !pcRs2.closedFlag, "RS: hangup dari akun sendiri TIDAK mengakhiri panggilan (PC failover tetap hidup)");
    selfSock.close();
    // hangup beneran dari peer → berakhir, sebab tercatat
    callee.send({ type: "hangup", to: callerName, payload: { reason: "bye" } });
    await waitFor(() => cp.rec.logs.some((l) => l.includes("PANGGILAN PUTUS: sebab=peer-hangup")), "rs: sebab putus tercatat");
    T.advance(800);
    ok(cp.rec.done >= 1, "RS: done() terpanggil sesudah hangup peer");
    callee.close();
  }

  // ================= (4) MEDIA DI HALAMAN WEB (v0.3.6) =================
  // Lubang v0.3.5: tidak ada asersi DOM buat render media — foto dari
  // APK tampil sebagai bubble teks kosong "@nama: " di web user.
  // Bagian ini memberi halaman ASLI frame persis seperti yang
  // diantar server & persis seperti yang dikirim APK (string mentah
  // urutan org.json), lalu memeriksa DOM-nya: live, offline, sesudah
  // reload (persisten), dan jalur PERBAIKAN (entry media tanpa url).
  function mkMediaPage(storage) {
    const rec = { gumCalls: [], pcs: [], offers: 0, answers: 0, alerts: [], offerOpts: [], fetchUrls: [], audioCtxs: [], oscs: [], gains: [], notifs: [] };
    const rtc = mkRtc(rec);
    const document = mkDocument();
    const FakeAC = mkAudio(rec);
    const sandbox = {
      document,
      localStorage: storage || mkLocalStorage(),
      location: { protocol: "http:", host: HOST },
      alert: (m) => rec.alerts.push(String(m)),
      fetch: (url, opts) => {
        const u = String(url);
        rec.fetchUrls.push(u);
        if (u.includes("/api/turn")) return Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve(JSON.parse(JSON.stringify(FAKE_TURN))) });
        return fetch("http://" + HOST + u, opts);
      },
      URL: { createObjectURL: (f) => "blob:fake-" + ((f && f.name) || "x"), revokeObjectURL: () => {} },
      navigator: { mediaDevices: { getUserMedia: rtc.gum } },
      WebSocket,
      RTCPeerConnection: rtc.FakePc,
      RTCSessionDescription: rtc.FakeDesc,
      RTCIceCandidate: rtc.FakeCandidate,
      // v0.3.13: stub WebAudio + Notification (peringatan pesan).
      AudioContext: FakeAC,
      webkitAudioContext: FakeAC,
      Notification: mkNotification(rec),
      setTimeout, clearTimeout, setInterval, clearInterval,
      console,
    };
    sandbox.window = sandbox;
    vm.createContext(sandbox);
    vm.runInContext(pageScript, sandbox, { filename: "page-script.js" });
    return { ctx: sandbox, doc: document, rec };
  }
  function openConvOf(page, name) {
    const btns = page.doc.getElementById("convs").children;
    const b = btns.find((x) => x.textContent.includes("@" + name));
    if (b && b.onclick) { b.onclick(); return true; }
    return false;
  }
  function allTags(el, acc) {
    acc = acc || [];
    for (const c of el.children || []) { acc.push(c); allTags(c, acc); }
    return acc;
  }
  {
    const MA = "medA" + stamp, MB = "medB" + stamp;
    const a = new NodeClient(WSURL); await a.opened;
    a.send({ type: "register", username: MA, email: MA + "@test.local", password: "rahasia123" });
    const aAuth = await a.waitFor((m) => m.type === "auth-ok", "media: A register");
    const pb = mkMediaPage();
    await webRegister(pb, MB);
    const png = Buffer.from("89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4890000000a49444154789c6360000000020001e221bc330000000049454e44ae426082", "hex");
    async function upReal(bytes, mime, kind, name) {
      const r = await fetch("http://" + HOST + "/api/upload", {
        method: "POST",
        headers: { Authorization: "Bearer " + aAuth.token, "Content-Type": mime, "X-Media-Kind": kind, "X-File-Name": encodeURIComponent(name) },
        body: bytes,
      });
      return r.json();
    }
    const upImg = await upReal(png, "image/png", "image", "IMG_apk.png");
    ok(upImg && upImg.ok && /^[a-f0-9]{32}$/.test(upImg.id || ""), "MEDIA-WEB: upload PNG (buat frame)", upImg && upImg.id);
    // --- frame PERSIS kiriman APK: string mentah urutan org.json
    // (type,to,body,id,media{id,kind,mime,size,name}) ---
    const apkFrame = '{"type":"chat","to":' + JSON.stringify(MB) + ',"body":"","id":"m' + stamp + '-1","media":{"id":"' +
      upImg.id + '","kind":"image","mime":"image/png","size":' + png.length + ',"name":"IMG_apk.png"}}';
    a.sendRaw(apkFrame);
    const ent1 = await waitFor(() => {
      const c = pb.ctx.convs[MA];
      return c && c.msgs.length ? c.msgs[c.msgs.length - 1] : null;
    }, "media-web: B menyimpan frame media dari A");
    ok(!!(ent1.media && ent1.media.url && ent1.media.url.includes("/api/file/" + upImg.id)),
      "MEDIA-WEB: entry B membawa media + url bertanda tangan");
    ok(openConvOf(pb, MA), "MEDIA-WEB: percakapan A dibuka di B");
    const tags1 = allTags(pb.doc.getElementById("chat"));
    const img1 = tags1.find((t) => t.tag === "img");
    ok(!!img1 && String(img1.src).includes("/api/file/" + upImg.id),
      "MEDIA-WEB: bubble foto = elemen <img> dengan src file yang benar", img1 && String(img1.src).slice(0, 70));
    ok(!tags1.some((t) => typeof t.textContent === "string" && t.textContent.startsWith("@" + MA + ": ")),
      "MEDIA-WEB: TIDAK ada bubble teks kosong '@nama: ' buat pesan media");
    // --- video + file (live) ---
    const upVid = await upReal(Buffer.concat([Buffer.from([0, 0, 0, 24]), Buffer.from("ftypmp42"), Buffer.from("vid-" + stamp)]), "video/mp4", "video", "vid.mp4");
    a.send({ type: "chat", to: MB, body: "", media: { id: upVid.id, kind: "video", mime: "video/mp4", size: 32, name: "vid.mp4" } });
    await waitFor(() => (pb.ctx.convs[MA] || { msgs: [] }).msgs.some((e) => e.media && e.media.kind === "video"), "media-web: frame video tersimpan");
    const upFil = await upReal(Buffer.from("isi file " + stamp), "text/plain", "file", "catatan.txt");
    a.send({ type: "chat", to: MB, body: "", media: { id: upFil.id, kind: "file", mime: "text/plain", size: 20, name: "catatan.txt" } });
    await waitFor(() => (pb.ctx.convs[MA] || { msgs: [] }).msgs.some((e) => e.media && e.media.kind === "file"), "media-web: frame file tersimpan");
    openConvOf(pb, MA);
    const tags2 = allTags(pb.doc.getElementById("chat"));
    const vid = tags2.find((t) => t.tag === "video");
    ok(!!vid && vid.controls === true && String(vid.src).includes("/api/file/" + upVid.id),
      "MEDIA-WEB: bubble video = elemen <video controls> dengan src benar");
    const lnk = tags2.find((t) => t.tag === "a");
    ok(!!lnk && String(lnk.href).includes("/api/file/" + upFil.id) && lnk.textContent.includes("catatan.txt"),
      "MEDIA-WEB: bubble file = link unduh dengan nama file", lnk && lnk.textContent);
    // --- media + CAPTION (live) ---
    const capLive = "keterangan live " + stamp;
    a.send({ type: "chat", to: MB, body: capLive, media: { id: upImg.id, kind: "image", mime: "image/png", size: png.length, name: "IMG_apk.png" } });
    await waitFor(() => (pb.ctx.convs[MA] || { msgs: [] }).msgs.some((e) => e.b === capLive), "media-web: frame media+caption tersimpan");
    openConvOf(pb, MA);
    const bubbles = pb.doc.getElementById("chat").children;
    const lastB = bubbles[bubbles.length - 1];
    const lastTags = allTags(lastB);
    ok(lastTags.some((t) => t.tag === "img") && lastTags.some((t) => t.textContent === capLive),
      "MEDIA-WEB: bubble media+caption = <img> + teks caption di bawahnya");
    const snipBtn = pb.doc.getElementById("convs").children.find((x) => x.textContent.includes("@" + MA));
    ok(!!snipBtn && snipBtn.textContent.includes("📷") && snipBtn.textContent.includes(capLive),
      "MEDIA-WEB: snippet daftar = label 📷 + caption", snipBtn && snipBtn.textContent);
    // --- OFFLINE: socket B ditutup, A kirim media+caption, B pulih ---
    const capOff = "caption antrean " + stamp;
    try { pb.ctx.ws.close(); } catch (e) {}
    await sleep(700);
    a.send({ type: "chat", to: MB, body: capOff, id: "m" + stamp + "-off", media: { id: upImg.id, kind: "image", mime: "image/png", size: png.length, name: "IMG_apk.png" } });
    const ackOff = await a.waitFor((m) => m.type === "chat-ack" && m.id === "m" + stamp + "-off", "media-web: ack antrean");
    ok(ackOff.status === "queued", "MEDIA-WEB: media+caption ke B offline -> ack queued");
    const entOff = await waitFor(() => {
      const c = pb.ctx.convs[MA];
      return c && c.msgs.some((e) => e.b === capOff) ? c.msgs.find((e) => e.b === capOff) : null;
    }, "media-web: antrean offline sampai ke halaman B", 15000);
    ok(!!(entOff.media && entOff.media.url), "MEDIA-WEB: entry offline membawa media + url segar");
    openConvOf(pb, MA);
    const tagsOff = allTags(pb.doc.getElementById("chat"));
    ok(tagsOff.filter((t) => t.tag === "img").length >= 2 && tagsOff.some((t) => t.textContent === capOff),
      "MEDIA-WEB: media antrean offline tampil sebagai <img> + caption");
    // --- PERSISTEN: instance halaman BARU, localStorage yang sama ---
    const pb2 = mkMediaPage(pb.ctx.localStorage);
    pb2.doc.getElementById("fId").value = MB;
    pb2.doc.getElementById("fPw").value = "rahasia123";
    pb2.doc.getElementById("bLogin").onclick();
    await waitFor(() => pb2.ctx.me === MB, "media-web: B login lagi (reload)");
    ok(openConvOf(pb2, MA), "MEDIA-WEB: percakapan A kebuka sesudah reload");
    const tagsRe = allTags(pb2.doc.getElementById("chat"));
    ok(tagsRe.some((t) => t.tag === "img" && String(t.src).includes("/api/file/" + upImg.id)) &&
      tagsRe.some((t) => t.textContent === capOff),
      "MEDIA-WEB: sesudah reload, media + caption TETAP tampil dari localStorage");
    try { pb.ctx.ws.close(); pb2.ctx.ws.close(); } catch (e) {}
    a.close();
  }

  // ================= (5) PERBAIKAN URL MEDIA + CAPTION FLOW (v0.3.6) ====
  {
    const RA = "fixA" + stamp, RB = "fixB" + stamp;
    const a = new NodeClient(WSURL); await a.opened;
    a.send({ type: "register", username: RA, email: RA + "@test.local", password: "rahasia123" });
    const aAuth = await a.waitFor((m) => m.type === "auth-ok", "fix: A register");
    const png = Buffer.from("89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4890000000a49444154789c6360000000020001e221bc330000000049454e44ae426082", "hex");
    const upR = await (await fetch("http://" + HOST + "/api/upload", {
      method: "POST",
      headers: { Authorization: "Bearer " + aAuth.token, "Content-Type": "image/png", "X-Media-Kind": "image", "X-File-Name": encodeURIComponent("IMG_fix.png") },
      body: png,
    })).json();
    ok(upR && upR.ok, "FIX: upload PNG buat entry rusak", upR && upR.id);
    // RB daftar lewat halaman ASLI → localStorage berisi token+user
    const store = mkLocalStorage();
    const p1 = mkMediaPage(store);
    await webRegister(p1, RB);
    try { p1.ctx.ws.close(); } catch (e) {}
    await sleep(400);
    // TANAM entry media RUSAK: persis bentuk yang dilihat user —
    // media ada id-nya tapi TANPA url (tersimpan begitu oleh
    // instance halaman lama) → halaman TIDAK boleh menampilkannya
    // sebagai bubble teks kosong; dia harus menukar id → URL segar.
    const poisoned = {};
    poisoned[RA] = { msgs: [{ f: RA, b: "", me: false, ts: Date.now(), media: { id: upR.id, kind: "image", mime: "image/png", size: png.length, name: "IMG_fix.png" } }], unread: 1 };
    store.setItem("d2cat-convs-" + RB, JSON.stringify(poisoned));
    const p2 = mkMediaPage(store);
    p2.doc.getElementById("fId").value = RB;
    p2.doc.getElementById("fPw").value = "rahasia123";
    p2.doc.getElementById("bLogin").onclick();
    await waitFor(() => p2.ctx.me === RB, "fix: RB login (instance baru)");
    ok(openConvOf(p2, RA), "FIX: percakapan berisi entry rusak kebuka");
    const tagsFix0 = allTags(p2.doc.getElementById("chat"));
    ok(!tagsFix0.some((t) => typeof t.textContent === "string" && t.textContent.startsWith("@" + RA + ": ")),
      "FIX: entry media tanpa url TIDAK jatuh jadi bubble teks kosong '@nama: '");
    ok(tagsFix0.some((t) => typeof t.textContent === "string" && t.textContent.includes("📷")),
      "FIX: selama URL belum ada, bubble = tile media 📷");
    const imgFix = await waitFor(() => {
      const t = allTags(p2.doc.getElementById("chat")).find((x) => x.tag === "img");
      return t && String(t.src).includes("/api/file/" + upR.id) ? t : null;
    }, "fix: img hasil perbaikan url", 12000);
    ok(!!imgFix, "FIX: halaman menukar id → URL segar via /api/file-url lalu render <img>");
    ok(p2.rec.fetchUrls.some((u) => u.includes("/api/file-url/" + upR.id)),
      "FIX: /api/file-url benar-benar dipanggil halaman");
    const entFix = (p2.ctx.convs[RA] || { msgs: [] }).msgs[0];
    ok(!!(entFix && entFix.media && entFix.media.url), "FIX: entry tersimpan ikut sembuh (url terisi)");
    try { p2.ctx.ws.close(); } catch (e) {}

    // --- CAPTION FLOW web: 📷 → pratinjau → ketik → Kirim ---
    const CB = "capB" + stamp;
    const pc2 = mkMediaPage();
    await webRegister(pc2, CB);
    const $c = (id) => pc2.doc.getElementById(id);
    // buka percakapan dengan RA lewat jalur UI halaman sendiri
    // (field "Chat baru" → user-exists → openConv)
    $c("fNew").value = RA;
    $c("bNew").onclick();
    await waitFor(() => pc2.ctx.peer === RA, "caption-web: percakapan RA terbuka");
    ok(typeof $c("bFoto").onclick === "function" && typeof $c("bAttach").onclick === "function" && $c("bFoto").onclick !== $c("bAttach").onclick,
      "CAPTION-WEB: ada DUA tombol lampiran berbeda (📷 Foto + 📎 File)");
    const srcHtml = fs.readFileSync("/home/hatch/workspace/wacall/server/worker.js", "utf8");
    ok(srcHtml.includes('id="fFoto" accept="image/*,video/*"'),
      "CAPTION-WEB: input 📷 ter-scope image/*,video/* di HTML halaman");
    $c("capBox").classList.add("hide"); // keadaan awal sesuai HTML asli
    $c("fFoto").files = [{ name: "foto-libur.jpg", type: "image/jpeg", size: 54321 }];
    $c("fFoto").onchange();
    ok(!pc2.doc.getElementById("capBox").classList.contains("hide"),
      "CAPTION-WEB: memilih foto membuka pratinjau + kolom keterangan");
    $c("fCap").value = "halo caption web";
    $c("bCapSend").onclick();
    const gotCap = await a.waitFor(
      (m) => m.type === "chat" && m.from === CB && m.body === "halo caption web" && m.media && m.media.kind === "image",
      "caption-web: A menerima frame media+caption dari halaman web", 12000);
    ok(!!gotCap, "CAPTION-WEB: frame terkirim membawa body=caption + media image");
    await waitFor(() => {
      const c = pc2.ctx.convs[RA];
      return c && c.msgs.some((e) => e.me && e.b === "halo caption web") ? true : null;
    }, "caption-web: entry pengirim tersimpan");
    const tagsCap = allTags(pc2.doc.getElementById("chat"));
    ok(tagsCap.some((t) => t.tag === "img") && tagsCap.some((t) => t.textContent === "halo caption web"),
      "CAPTION-WEB: bubble pengirim = <img> + caption di bawahnya");
    try { pc2.ctx.ws.close(); } catch (e) {}
    a.close();
  }

  // ================= (6) AKSI PESAN DI HALAMAN WEB (v0.3.7) ======
  // Menu tekan-lama / klik-kanan di bubble ASLI: Salin (clipboard
  // stub), Edit (prompt stub, cuma pesan sendiri), Hapus (pesan
  // sendiri = placeholder + relay keluar; pesan peer = hilang
  // lokal TANPA relay), dan relay MASUK chat-edit/chat-delete
  // memperbarui percakapan yang sedang terbuka secara live.
  {
    const XA = "actA" + stamp, XB = "actB" + stamp;
    const a = new NodeClient(WSURL); await a.opened;
    a.send({ type: "register", username: XA, email: XA + "@test.local", password: "rahasia123" });
    await a.waitFor((m) => m.type === "auth-ok", "aksi: A register");
    const px = mkMediaPage();
    await webRegister(px, XB);
    const $x = (id) => px.doc.getElementById(id);
    let clip = null;
    px.ctx.navigator.clipboard = { writeText: (t) => { clip = t; return Promise.resolve(); } };
    px.ctx.prompt = () => "teks web SESUDAH edit";
    const findBubble = (txt) => $x("chat").children.find((b) =>
      allTags(b).some((t) => typeof t.textContent === "string" && t.textContent.includes(txt)));

    // --- pesan PEER: menu tanpa Edit, Salin, relay masuk ---
    a.send({ type: "chat", to: XB, body: "pesan buat diuji", id: "px-1-" + stamp });
    await waitFor(() => {
      const c = px.ctx.convs[XA];
      return c && c.msgs.some((e) => e.id === "px-1-" + stamp) ? true : null;
    }, "aksi: pesan A tersimpan di halaman B");
    ok(openConvOf(px, XA), "AKSI-WEB: percakapan A dibuka");
    const bub1 = findBubble("pesan buat diuji");
    ok(!!bub1 && typeof bub1.oncontextmenu === "function", "AKSI-WEB: bubble punya handler klik-kanan (menu aksi)");
    bub1.oncontextmenu({ preventDefault() {} });
    ok(!$x("msgMenu").classList.contains("hide"), "AKSI-WEB: klik kanan membuka menu aksi");
    ok($x("mEdit").style.display === "none", "AKSI-WEB: tombol Edit SEMBUNYI buat pesan peer");
    $x("mCopy").onclick();
    ok(clip === "pesan buat diuji", "AKSI-WEB: Salin menulis teks pesan ke clipboard", JSON.stringify(clip));
    ok($x("msgMenu").classList.contains("hide"), "AKSI-WEB: menu tertutup sesudah Salin");
    a.send({ type: "chat-edit", to: XB, id: "px-1-" + stamp, body: "pesan HASIL edit" });
    await waitFor(() => {
      const c = px.ctx.convs[XA];
      const e = c && c.msgs.find((x) => x.id === "px-1-" + stamp);
      return e && e.b === "pesan HASIL edit" && e.edited ? true : null;
    }, "aksi: relay chat-edit diterapkan halaman");
    ok(!!findBubble("pesan HASIL edit"), "AKSI-WEB: relay edit masuk mengubah teks bubble");
    ok(allTags($x("chat")).some((t) => t.textContent === "diedit"), "AKSI-WEB: penanda 'diedit' tampil di bubble");
    a.send({ type: "chat-delete", to: XB, id: "px-1-" + stamp });
    await waitFor(() => {
      const c = px.ctx.convs[XA];
      const e = c && c.msgs.find((x) => x.id === "px-1-" + stamp);
      return e && e.deleted ? true : null;
    }, "aksi: relay chat-delete diterapkan halaman");
    ok(!!findBubble("🚫 Pesan ini telah dihapus"), "AKSI-WEB: relay delete masuk → placeholder '🚫 Pesan ini telah dihapus'");

    // --- pesan SENDIRI: id web, Edit tampil, relay keluar ---
    $x("fMsg").value = "pesan web asli";
    $x("bSend").onclick();
    const ownFrame = await a.waitFor((m) => m.type === "chat" && m.from === XB && m.body === "pesan web asli", "aksi: A menerima chat dari halaman web");
    ok(typeof ownFrame.id === "string" && ownFrame.id.startsWith("w"), "AKSI-WEB: frame chat web membawa id", ownFrame.id);
    openConvOf(px, XA);
    const bubOwn = findBubble("pesan web asli");
    ok(!!bubOwn, "AKSI-WEB: bubble pesan sendiri tampil");
    bubOwn.oncontextmenu({ preventDefault() {} });
    ok($x("mEdit").style.display !== "none", "AKSI-WEB: tombol Edit TAMPIL buat pesan sendiri");
    $x("mEdit").onclick();
    const editFrame = await a.waitFor((m) => m.type === "chat-edit" && m.from === XB && m.id === ownFrame.id, "aksi: A menerima relay chat-edit web");
    ok(editFrame.body === "teks web SESUDAH edit", "AKSI-WEB: relay chat-edit web membawa body baru", editFrame.body);
    ok(!!findBubble("teks web SESUDAH edit"), "AKSI-WEB: bubble sendiri berubah sesudah edit");
    const bubOwn2 = findBubble("teks web SESUDAH edit");
    bubOwn2.oncontextmenu({ preventDefault() {} });
    $x("mDel").onclick();
    await a.waitFor((m) => m.type === "chat-delete" && m.from === XB && m.id === ownFrame.id, "aksi: A menerima relay chat-delete web");
    ok(true, "AKSI-WEB: hapus pesan sendiri mengirim relay chat-delete ke peer");
    ok(!!findBubble("🚫 Kamu menghapus pesan ini"), "AKSI-WEB: bubble sendiri jadi placeholder '🚫 Kamu menghapus pesan ini'");

    // --- hapus pesan PEER: hilang lokal, TANPA relay ---
    a.send({ type: "chat", to: XB, body: "hapus lokal saja", id: "px-2-" + stamp });
    await waitFor(() => {
      const c = px.ctx.convs[XA];
      return c && c.msgs.some((e) => e.id === "px-2-" + stamp) ? true : null;
    }, "aksi: pesan peer kedua tersimpan");
    openConvOf(px, XA);
    const bubP = findBubble("hapus lokal saja");
    bubP.oncontextmenu({ preventDefault() {} });
    $x("mDel").onclick();
    await sleep(500);
    ok(!(px.ctx.convs[XA] || { msgs: [] }).msgs.some((e) => e.id === "px-2-" + stamp),
      "AKSI-WEB: hapus pesan peer = entri hilang dari penyimpanan lokal");
    ok(!a.inbox.some((m) => m.type === "chat-delete" && m.id === "px-2-" + stamp),
      "AKSI-WEB: hapus lokal TIDAK mengirim relay apa pun");

    // --- v0.3.7 (UI): saklar Paksa Relay + tombol panggilan hijau ---
    const sw = $x("fRelay");
    ok(!!sw && typeof sw.onclick === "function", "UI-WEB: saklar Paksa Relay ada dan bisa diklik (bukan centang)");
    const before = px.ctx.localStorage.getItem("d2cat-relay");
    sw.onclick();
    const after1 = px.ctx.localStorage.getItem("d2cat-relay");
    ok(after1 === (before === "1" ? "0" : "1"), "UI-WEB: saklar membalik setting d2cat-relay (key sama)", String(before) + " -> " + String(after1));
    ok(sw.style.background === (after1 === "1" ? "#00a884" : "#374248"),
      "UI-WEB: warna jalur saklar mengikuti ON (hijau) / OFF (abu)", sw.style.background);
    const kb = $x("fRelayKnob");
    ok(!!kb && kb.style.left === (after1 === "1" ? "23px" : "3px"), "UI-WEB: kenop saklar pindah sisi sesuai ON/OFF", kb && kb.style.left);
    sw.onclick();
    ok(px.ctx.localStorage.getItem("d2cat-relay") === (after1 === "1" ? "0" : "1"), "UI-WEB: saklar bisa dibalik lagi");
    px.ctx.localStorage.removeItem("d2cat-relay");
    const srcHtml2 = fs.readFileSync("/home/hatch/workspace/wacall/server/worker.js", "utf8");
    ok(!srcHtml2.includes('id="bVideo" class="grey"') && !srcHtml2.includes('id="bDialVideo" class="grey"'),
      "UI-WEB: tombol 🎥 Video TIDAK abu-abu lagi (hijau #00a884 seperti Panggil)");
    ok(srcHtml2.includes("#bVoice,#bVideo,#bDialVoice,#bDialVideo{background:#00a884;color:#fff}"),
      "UI-WEB: CSS menegaskan tombol panggilan hijau terang + teks putih");
    ok(!srcHtml2.includes('type="checkbox" id="fRelay"'), "UI-WEB: tidak ada checkbox fRelay tersisa");
    try { px.ctx.ws.close(); } catch (e) {}
    a.close();
  }

  // ================= (7) CATATAN PANGGILAN (v0.3.9) ==============
  // Frame call-log dari server (dihasilkan Hub Miniflare dari
  // urutan frame ASLI) dirender halaman web sebagai bubble SISTEM
  // di tengah + badge 📞 merah di daftar; membuka percakapan
  // membersihkan badge; arah sebaliknya (halaman menelepon, peer
  // menolak) menghasilkan entri "declined" tanpa badge. Entri
  // missed diuji lewat jalur antrean offline (call-start pas peer
  // offline → catatan diantar pas login) — jalur live men-switch
  // percakapan yang terbuka lewat incoming(), jadi badge memang
  // cuma bisa naik dari catatan yang datang pas percakapan lain
  // (atau tidak ada) yang sedang dibuka.
  {
    const LA = "logA" + stamp, LB = "logB" + stamp;
    const a = new NodeClient(WSURL); await a.opened;
    a.send({ type: "register", username: LA, email: LA + "@test.local", password: "rahasia123" });
    await a.waitFor((m) => m.type === "auth-ok", "calllog: A register");
    // B didaftarkan lewat node lalu OFFLINE — halaman webnya dibuka
    // SESUDAH ada catatan mengantre, jadi badge diuji di jalur
    // antrean offline (jalur live men-switch percakapan terbuka
    // lewat incoming(), sama seperti perilaku halaman sekarang).
    const bReg = new NodeClient(WSURL); await bReg.opened;
    bReg.send({ type: "register", username: LB, email: LB + "@test.local", password: "rahasia123" });
    await bReg.waitFor((m) => m.type === "auth-ok", "calllog: B register (node)");
    bReg.close();
    await sleep(500);
    // --- A menelepon B (video) pas B offline → missed mengantre ---
    a.send({ type: "call-start", to: LB, mode: "video" });
    await a.waitFor((m) => m.type === "call-failed" && m.reason === "offline", "calllog: call-start ke B offline");
    await sleep(300);
    const px = mkMediaPage();
    const $x = (id) => px.doc.getElementById(id);
    $x("fId").value = LB; $x("fPw").value = "rahasia123";
    $x("bLogin").onclick();
    await waitFor(() => px.ctx.me === LB, "calllog: B login di halaman web");
    const findBubble = (txt) => $x("chat").children.find((b) =>
      allTags(b).some((t) => typeof t.textContent === "string" && t.textContent.includes(txt)));
    await waitFor(() => {
      const c = px.ctx.convs[LA];
      return c && c.msgs.some((e) => e.kind === "calllog") ? true : null;
    }, "calllog: entri call-log tersimpan di halaman B");
    const conv = px.ctx.convs[LA];
    const ent = conv.msgs.find((e) => e.kind === "calllog");
    ok(ent && ent.outcome === "missed" && ent.mode === "video" && ent.me === false,
      "CALLLOG-WEB: entri missed/video tersimpan sebagai kind=calllog", JSON.stringify(ent));
    ok(conv.missed === 1, "CALLLOG-WEB: penghitung missed percakapan = 1 (terpisah dari unread)", "missed=" + conv.missed + " unread=" + conv.unread);
    const badge = allTags($x("convs")).find((t) => t.style && t.style.background === "#e01e26");
    ok(!!badge && badge.textContent.includes("📞"), "CALLLOG-WEB: badge 📞 merah tampil di baris percakapan", badge && badge.textContent);

    // --- buka percakapan: badge bersih + bubble sistem tampil ---
    ok(openConvOf(px, LA), "CALLLOG-WEB: percakapan A dibuka");
    ok(px.ctx.convs[LA].missed === 0, "CALLLOG-WEB: membuka percakapan membersihkan penghitung missed");
    ok(!allTags($x("convs")).some((t) => t.style && t.style.background === "#e01e26"),
      "CALLLOG-WEB: badge 📞 hilang dari daftar sesudah dibuka");
    const bub = findBubble("Panggilan video tak terjawab");
    ok(!!bub, "CALLLOG-WEB: bubble sistem 'Panggilan video tak terjawab' tampil di tengah chat");
    ok(!!bub && allTags(bub).concat([bub]).every((t) => typeof t.oncontextmenu !== "function"),
      "CALLLOG-WEB: bubble call-log TIDAK punya menu tekan-lama/klik-kanan");

    // --- B menelepon A lewat UI, A menolak → B: declined, no badge ---
    $x("fDial").value = LA;
    $x("bVoice").onclick();
    const offerFromPage = await a.waitFor((m) => m.type === "call-offer" && m.from === LB, "calllog: offer dari halaman B sampai di A");
    ok(!!offerFromPage, "CALLLOG-WEB: halaman B menelepon A (offer terkirim)");
    a.send({ type: "hangup", to: LB, payload: { reason: "rejected" } });
    await waitFor(() => {
      const c = px.ctx.convs[LA];
      return c && c.msgs.some((e) => e.kind === "calllog" && e.outcome === "declined") ? true : null;
    }, "calllog: entri declined tersimpan di halaman B");
    const entD = px.ctx.convs[LA].msgs.find((e) => e.kind === "calllog" && e.outcome === "declined");
    ok(entD && entD.me === true, "CALLLOG-WEB: entri declined tercatat di percakapan penelepon (me=true)");
    ok(px.ctx.convs[LA].missed === 0, "CALLLOG-WEB: declined TIDAK menaikkan penghitung missed");
    ok(!!findBubble("Panggilan suara ditolak"), "CALLLOG-WEB: bubble sistem 'Panggilan suara ditolak' tampil");
    try { px.ctx.ws.close(); } catch (e) {}
    a.close();
  }

  // ================= (8) v0.3.11: PAKSA RELAY = TCP KETAT =======
  // Pilihan user 2026-12-09 12:44: saklar ON → RTCPeerConnection
  // cuma boleh menerima TURN tcp/tls. FAKE_TURN berisi 2 URL TURN
  // udp (3478 + 443) → dropped harus tepat 2 di call.html.
  {
    // --- WEB: dua halaman, saklar ON di localStorage ---
    const A = "tcpA" + stamp, B = "tcpB" + stamp;
    const pa = mkWebPage(HOST, pageScript);
    const pb = mkWebPage(HOST, pageScript);
    pa.ctx.localStorage.setItem("d2cat-relay", "1");
    pb.ctx.localStorage.setItem("d2cat-relay", "1");
    await webRegister(pa, A);
    await webRegister(pb, B);
    pa.doc.getElementById("fDial").value = B;
    pa.doc.getElementById("bDialVoice").onclick();
    const incBox = await waitFor(() => {
      const box = pb.doc.getElementById("incoming");
      return box.children.length >= 3 ? box : null;
    }, "tcp-web: B incoming tampil");
    ok(!!incBox, "TCP-WEB: offer sampai di B dengan saklar relay ON");
    const cfgA = pa.rec.pcs[0].cfg || {};
    ok(cfgA.iceTransportPolicy === "relay", "TCP-WEB: iceTransportPolicy=relay di PC penelpon", String(cfgA.iceTransportPolicy));
    const kindsA = iceKinds(pa.rec.pcs[0]);
    ok(!kindsA.turnUdp && kindsA.turnTcp && kindsA.turns443 && !kindsA.stun,
      "TCP-WEB: PC penelpon cuma menerima TURN tcp/tls (nol udp, nol stun)", JSON.stringify(kindsA));
    const btnOk = incBox.children.find((c) => c.textContent === "Terima");
    btnOk.onclick();
    await waitFor(() => pa.ctx.pc && pa.ctx.pc.remoteDescription, "tcp-web: A menerima answer");
    const cfgB = pb.rec.pcs[0].cfg || {};
    ok(cfgB.iceTransportPolicy === "relay", "TCP-WEB: iceTransportPolicy=relay di PC penerima", String(cfgB.iceTransportPolicy));
    const kindsB = iceKinds(pb.rec.pcs[0]);
    ok(!kindsB.turnUdp && kindsB.turnTcp && kindsB.turns443 && !kindsB.stun,
      "TCP-WEB: PC penerima cuma menerima TURN tcp/tls (nol udp, nol stun)", JSON.stringify(kindsB));
    try { pa.ctx.ws.close(); pb.ctx.ws.close(); } catch (e) {}

    // --- CALL.HTML: caller dengan cfg.relay=true ---
    const calleeName = "tcpnc" + stamp;
    const callerName = "tcpac" + stamp;
    const callee = new NodeClient(WSURL); await callee.opened;
    callee.send({ type: "register", username: calleeName, email: calleeName + "@test.local", password: "rahasia123" });
    await callee.waitFor((m) => m.type === "auth-ok", "tcp call.html: callee register");
    const callerReg = new NodeClient(WSURL); await callerReg.opened;
    callerReg.send({ type: "register", username: callerName, email: callerName + "@test.local", password: "rahasia123" });
    const callerAuth = await callerReg.waitFor((m) => m.type === "auth-ok", "tcp call.html: caller register");
    callerReg.close();
    const cp = mkCallPage(callScript, {
      ws: WSURL, token: callerAuth.token, peer: calleeName, mode: "voice", role: "caller", me: callerName, relay: true,
    }, "", HOST);
    const offerMsg = await callee.waitFor(
      (m) => m.type === "call-offer" && m.from === callerName,
      "tcp call.html: offer terkirim ke peer"
    );
    ok(!!offerMsg, "TCP-CALLHTML: offer terkirim dengan cfg.relay=true");
    const cfgC = cp.rec.pcs[0].cfg || {};
    ok(cfgC.iceTransportPolicy === "relay", "TCP-CALLHTML: iceTransportPolicy=relay", String(cfgC.iceTransportPolicy));
    const kindsC = iceKinds(cp.rec.pcs[0]);
    ok(!kindsC.turnUdp && kindsC.turnTcp && kindsC.turns443 && !kindsC.stun,
      "TCP-CALLHTML: PC cuma menerima TURN tcp/tls (nol udp, nol stun)", JSON.stringify(kindsC));
    ok(cp.rec.logs.some((l) => l.includes("mode TCP ketat: 2 entri TURN UDP dibuang")),
      "TCP-CALLHTML: Log mencatat 'mode TCP ketat: 2 entri TURN UDP dibuang'",
      cp.rec.logs.filter((l) => l.includes("TCP ketat")).join(" | "));
    const siapLine = cp.rec.logs.find((l) => l.includes("iceServers siap")) || "";
    const siapKinds = siapLine.slice(siapLine.indexOf("["));
    ok(siapKinds.includes("turn-tcp") && siapKinds.includes("turns-tls") && !siapKinds.includes("turn-udp") && !siapKinds.includes("stun"),
      "TCP-CALLHTML: baris 'iceServers siap' menampilkan daftar TERSARING", siapLine);
    callee.close();
  }

  // ================= (9) v0.3.13: AMBANG RESTART DINI + SINYAL CONNECTED ====
  // (a) call.html relay ON: restart dini menembak di 4 dtk
  // connecting, BUKAN 8 — percobaan ICE pertama mode relay tidak
  // pernah selesai alami (vonis S6/S7/S8 v0.3.10), jadi ambang
  // lama cuma membuang 4 dtk (log HP 13:43: suara baru ngalir
  // ±20 dtk sesudah offer). (b) relay OFF: v0.3.16 — tulang
  // punggung v0.3.13 DIPULIHKAN (restart dini 8 dtk di PC yang
  // sama; TIDAK ada failover di 4 dtk — itu regresi v0.3.14);
  // failover TCP baru menembak pas PC "failed" (rincinya di
  // seksi 11). (c) pas
  // connectionState jadi "connected", halaman WAJIB menembak
  // bridge D2cat.connected() — Kotlin menerapkan ulang rute
  // speaker di momen itu (obat volume speaker pencetan pertama).
  async function earlyRestartCase(relay, label) {
    const calleeName = "er" + (relay ? "R" : "D") + "peer" + stamp;
    const callerName = "er" + (relay ? "R" : "D") + "call" + stamp;
    const callee = new NodeClient(WSURL); await callee.opened;
    callee.send({ type: "register", username: calleeName, email: calleeName + "@test.local", password: "rahasia123" });
    await callee.waitFor((m) => m.type === "auth-ok", label + ": callee register");
    const reg = new NodeClient(WSURL); await reg.opened;
    reg.send({ type: "register", username: callerName, email: callerName + "@test.local", password: "rahasia123" });
    const auth = await reg.waitFor((m) => m.type === "auth-ok", label + ": caller register");
    reg.close();
    const cfgObj = { ws: WSURL, token: auth.token, peer: calleeName, mode: "voice", role: "caller", me: callerName };
    if (relay) cfgObj.relay = true;
    const cp = mkCallPage(callScript, cfgObj, "", HOST, { fakeTimers: true, recWs: true });
    const T = cp.timers;
    await callee.waitFor((m) => m.type === "call-offer" && m.from === callerName, label + ": offer awal");
    const pc = cp.rec.pcs[0];
    ok(!!pc, label + ": RTCPeerConnection terbentuk");
    if (relay) ok(pc.cfg.iceTransportPolicy === "relay", label + ": PC benar-benar mode relay (premis ambang 4 dtk)");
    ok(cp.rec.oscs.some((o) => o.frequency.value === 425 && o.started),
      label + ": ringback 425 Hz bunyi selama fase dering");
    const restarts = () => callee.inbox.filter((m) => m.type === "call-offer" && m.payload && m.payload.restart === true && !m.payload.failoverTcp).length;
    const failovers = () => callee.inbox.filter((m) => m.type === "call-offer" && m.payload && m.payload.failoverTcp === true).length;
    pc.connectionState = "connecting"; pc.iceConnectionState = "checking";
    pc.onconnectionstatechange();
    if (relay) {
      // Mode relay TIDAK berubah dari v0.3.13: restart dini 4 dtk
      // di PC yang sama (failover TCP tidak berlaku — sudah TCP).
      T.advance(3999);
      await sleep(250);
      ok(restarts() === 0 && failovers() === 0, label + ": TIDAK ada restart sebelum ambang 4 dtk", "restart=" + restarts());
      T.advance(2);
      const rOff = await callee.waitFor(
        (m) => m.type === "call-offer" && m.payload && m.payload.restart === true && !m.payload.failoverTcp,
        label + ": offer restart sesudah ambang");
      ok(!!rOff, label + ": restart dini menembak TEPAT di ambang 4 dtk");
      ok(cp.rec.logs.some((l) => l.includes("ICE RESTART DINI (relay, ambang 4 dtk)")),
        label + ": baris Log restart menyebut ambang", "ICE RESTART DINI (relay, ambang 4 dtk)");
      pc.connectionState = "connected"; pc.iceConnectionState = "connected";
      pc.onconnectionstatechange();
    } else {
      // v0.3.16: mode langsung kembali ke perilaku v0.3.13 —
      // diam sebelum 4 dtk, di 4 dtk TIDAK ADA failover (timer
      // buta v0.3.14 dicabut: di jalur asli user, negosiasi PC
      // pertama yang sehat pun masih berjalan di detik itu),
      // restart dini 8 dtk di PC YANG SAMA, dan failover TCP
      // baru menembak pas PC mencapai "failed". Connected di PC
      // failover tetap menembak bridge + menghentikan ringback.
      T.advance(3999);
      await sleep(250);
      ok(restarts() === 0 && failovers() === 0 && cp.rec.pcs.length === 1,
        label + ": TIDAK ada restart/failover sebelum 4 dtk", "restart=" + restarts() + " failover=" + failovers());
      T.advance(2);
      await sleep(250);
      ok(restarts() === 0 && failovers() === 0 && cp.rec.pcs.length === 1,
        label + ": di 4 dtk TIDAK ada failover (regresi v0.3.14 dicabut — negosiasi dibiarkan hidup)");
      T.advance(4000);
      const rOff = await callee.waitFor(
        (m) => m.type === "call-offer" && m.payload && m.payload.restart === true && !m.payload.failoverTcp,
        label + ": offer restart dini 8 dtk");
      ok(!!rOff, label + ": restart dini 8 dtk menembak (perilaku v0.3.13)");
      ok(cp.rec.pcs.length === 1, label + ": restart dini TIDAK membangun PC baru");
      pc.connectionState = "failed"; pc.iceConnectionState = "failed";
      pc.onconnectionstatechange();
      const fOff = await callee.waitFor(
        (m) => m.type === "call-offer" && m.payload && m.payload.failoverTcp === true,
        label + ": offer failover sesudah PC failed");
      ok(!!fOff, label + ": PC failed → FAILOVER TCP (percobaan terbukti mati baru diganti)");
      ok(cp.rec.pcs.length === 2, label + ": PC dibangun ulang HANYA sesudah failed");
      const pc2 = cp.rec.pcs[1];
      pc2.connectionState = "connected"; pc2.iceConnectionState = "connected";
      pc2.onconnectionstatechange();
    }
    ok(cp.rec.connectedCalls >= 1, label + ": bridge D2cat.connected() terpanggil pas connected", "connectedCalls=" + cp.rec.connectedCalls);
    ok(cp.rec.audioCtxs.length >= 1 && cp.rec.audioCtxs.every((c) => c.state === "closed"),
      label + ": ringback BERHENTI pas connected (konteks audio ditutup)");
    callee.close();
  }
  await earlyRestartCase(true, "AMBANG-RELAY");
  await earlyRestartCase(false, "AMBANG-LANGSUNG");

  // --- WEB (cermin): relay ON → restart dini di ±4 dtk, baris log
  // console menyebut ambang 4 dtk. Timer ASLI di sini (mkWebPage
  // tidak punya jam virtual) — ukur waktu tembak offer restart.
  {
    const A = "erwA" + stamp, B = "erwB" + stamp;
    const pa = mkWebPage(HOST, pageScript);
    const pb = mkWebPage(HOST, pageScript);
    pa.ctx.localStorage.setItem("d2cat-relay", "1");
    pb.ctx.localStorage.setItem("d2cat-relay", "1");
    await webRegister(pa, A);
    await webRegister(pb, B);
    pa.doc.getElementById("fDial").value = B;
    pa.doc.getElementById("bDialVoice").onclick();
    const incBox = await waitFor(() => {
      const box = pb.doc.getElementById("incoming");
      return box.children.length >= 3 ? box : null;
    }, "erw: B incoming tampil");
    const btnOk = incBox.children.find((c) => c.textContent === "Terima");
    btnOk.onclick();
    await waitFor(() => pa.ctx.pc && pa.ctx.pc.remoteDescription, "erw: A menerima answer");
    const restartOpts = () => pa.rec.offerOpts.filter((o) => o && o.iceRestart === true).length;
    ok(restartOpts() === 0, "AMBANG-WEB: belum ada offer restart sebelum state dipaksa connecting");
    const origLog = console.log;
    const captured = [];
    console.log = (...a) => { captured.push(a.join(" ")); };
    let elapsed = -1;
    try {
      const pcA = pa.ctx.pc;
      const t0 = Date.now();
      pcA.connectionState = "connecting";
      pcA.onconnectionstatechange();
      while (Date.now() - t0 < 3400) { if (restartOpts() > 0) break; await sleep(150); }
      ok(restartOpts() === 0, "AMBANG-WEB: TIDAK ada restart sebelum 3,4 dtk (ambang relay bukan <4 dtk)", "restart=" + restartOpts());
      while (Date.now() - t0 < 7000) { if (restartOpts() > 0) { elapsed = Date.now() - t0; break; } await sleep(150); }
    } finally {
      console.log = origLog;
    }
    ok(elapsed >= 3400 && elapsed < 7000, "AMBANG-WEB: restart dini web menembak di ±4 dtk", "elapsed=" + elapsed + "ms");
    ok(captured.some((l) => l.includes("ICE RESTART DINI (relay, ambang 4 dtk)")),
      "AMBANG-WEB: console mencatat 'ICE RESTART DINI (relay, ambang 4 dtk)'",
      captured.filter((l) => l.includes("RESTART DINI")).join(" | ") || "TIDAK ADA");
    ok(pa.rec.oscs.some((o) => o.frequency.value === 425 && o.started),
      "AMBANG-WEB: ringback 425 Hz bunyi selama fase dering (termasuk pas restart)");
    const pcAw = pa.ctx.pc;
    pcAw.connectionState = "connected";
    pcAw.onconnectionstatechange();
    ok(pa.rec.audioCtxs.length >= 1 && pa.rec.audioCtxs.every((c) => c.state === "closed"),
      "AMBANG-WEB: ringback BERHENTI pas connected (konteks audio ditutup)");
    try { pa.ctx.ws.close(); pb.ctx.ws.close(); } catch (e) {}
  }

  // ================= (10) v0.3.13: NOTIFIKASI + MEOW WEB ======
  // Pesan masuk buat percakapan yang TIDAK sedang dibuka:
  //  - tab tersembunyi + izin Notification "granted" (stub) →
  //    notifikasi sistem (judul @pengirim, isi cuplikan) + meow.
  //  - percakapan pengirim SEDANG dibuka → diam total.
  //  - tab kelihatan, percakapan lain yang terbuka → meow saja,
  //    tanpa notifikasi sistem.
  {
    const NA = "ntfA" + stamp, NB = "ntfB" + stamp, NC = "ntfC" + stamp;
    const a = new NodeClient(WSURL); await a.opened;
    a.send({ type: "register", username: NA, email: NA + "@test.local", password: "rahasia123" });
    await a.waitFor((m) => m.type === "auth-ok", "ntf: A register");
    const c = new NodeClient(WSURL); await c.opened;
    c.send({ type: "register", username: NC, email: NC + "@test.local", password: "rahasia123" });
    await c.waitFor((m) => m.type === "auth-ok", "ntf: C register");
    const pb = mkMediaPage();
    await webRegister(pb, NB);
    // --- tab TERSEMBUNYI, belum ada percakapan yang dibuka ---
    pb.doc.hidden = true;
    const oscsBefore1 = pb.rec.oscs.length;
    a.send({ type: "chat", to: NB, body: "halo notif " + stamp });
    await waitFor(() => {
      const cv = pb.ctx.convs[NA];
      return cv && cv.msgs.length >= 1 ? true : null;
    }, "ntf: pesan A tersimpan di halaman B");
    ok(pb.rec.notifs.length === 1, "NOTIF-WEB: tab tersembunyi → 1 notifikasi sistem", "notifs=" + pb.rec.notifs.length);
    ok(pb.rec.notifs.length === 1 && pb.rec.notifs[0].title.includes("@" + NA) && pb.rec.notifs[0].body.includes("halo notif"),
      "NOTIF-WEB: notifikasi = judul @pengirim + cuplikan isi", JSON.stringify(pb.rec.notifs[0] || {}));
    ok(pb.rec.oscs.length > oscsBefore1, "NOTIF-WEB: meow ikut bunyi (oscillator baru mulai)");
    // --- percakapan A DIBUKA → pesan berikutnya diam total ---
    ok(openConvOf(pb, NA), "NOTIF-WEB: percakapan A dibuka di B");
    const oscsBefore2 = pb.rec.oscs.length;
    a.send({ type: "chat", to: NB, body: "kedua " + stamp });
    await waitFor(() => {
      const cv = pb.ctx.convs[NA];
      return cv && cv.msgs.length >= 2 ? true : null;
    }, "ntf: pesan kedua tersimpan");
    ok(pb.rec.notifs.length === 1, "NOTIF-WEB: percakapan terbuka → TIDAK ada notifikasi baru");
    ok(pb.rec.oscs.length === oscsBefore2, "NOTIF-WEB: percakapan terbuka → TIDAK ada meow baru");
    // --- tab KELIHATAN, yang terbuka percakapan A, C yang kirim ---
    pb.doc.hidden = false;
    const oscsBefore3 = pb.rec.oscs.length;
    c.send({ type: "chat", to: NB, body: "dari c " + stamp });
    await waitFor(() => {
      const cv = pb.ctx.convs[NC];
      return cv && cv.msgs.length >= 1 ? true : null;
    }, "ntf: pesan C tersimpan");
    ok(pb.rec.notifs.length === 1, "NOTIF-WEB: tab kelihatan → TIDAK ada notifikasi sistem");
    ok(pb.rec.oscs.length > oscsBefore3, "NOTIF-WEB: tab kelihatan + percakapan lain terbuka → meow tetap bunyi");
    try { pb.ctx.ws.close(); } catch (e) {}
    a.close(); c.close();
  }

  // ================= (11) v0.3.14: FAILOVER TCP + TEMA WEB ====
  // Permintaan user 2026-12-09 21:19: (a) tema gelap/terang;
  // (b) koneksi awal (UDP/campuran) yang TERBUKTI mati →
  // percobaan ke-2 WAJIB jalur TCP (PC dibangun ulang dengan
  // TURN tcp/tls saja + policy relay), penerima konvergen lewat
  // offer failoverTcp. Mode relay TIDAK berubah.
  // v0.3.16: pemicu failover BUKAN timer 4 dtk lagi (regresi
  // v0.3.14 — vonis A/B user: v14 TCP mati, v13 lancar) tapi
  // state "failed" + tali panjang 12 dtk; plus penanganan glare
  // perfect-negotiation (kasus FO-GLARE di bawah).
  {
    // --- tema web: statis + fungsional (label tombol + storage) ---
    const wsrc = fs.readFileSync("/home/hatch/workspace/wacall/server/worker.js", "utf8");
    ok(wsrc.includes(":root.light{--bg:#f0f2f5"), "TEMA-WEB: palet terang :root.light ada di CSS");
    ok(wsrc.includes("var(--bg)") && wsrc.includes("var(--peer)") && wsrc.includes("var(--me)"),
      "TEMA-WEB: CSS memakai variables (bg/peer/me)");
    // halaman dengan storage yang SUDAH berisi pilihan "light":
    // applyThemeWeb jalan pas muat — label tombol harus
    // "🌙 Tema" (sedang terang, ketuk → gelap).
    const themeStorage = mkLocalStorage();
    themeStorage.setItem("d2cat-theme", "light");
    const tp3 = (() => {
      const rec = { gumCalls: [], pcs: [], offers: 0, answers: 0, alerts: [], offerOpts: [], fetchUrls: [], audioCtxs: [], oscs: [], gains: [], notifs: [] };
      const rtc = mkRtc(rec);
      const document = mkDocument();
      const FakeAC = mkAudio(rec);
      const sandbox = {
        document, localStorage: themeStorage,
        location: { protocol: "http:", host: HOST },
        alert: (m) => rec.alerts.push(String(m)),
        fetch: mkFetch(rec),
        navigator: { mediaDevices: { getUserMedia: rtc.gum } },
        WebSocket, RTCPeerConnection: rtc.FakePc, RTCSessionDescription: rtc.FakeDesc, RTCIceCandidate: rtc.FakeCandidate,
        MediaStream: rtc.FakeStream, AudioContext: FakeAC, webkitAudioContext: FakeAC,
        Notification: mkNotification(rec),
        setTimeout, clearTimeout, setInterval, clearInterval, console,
      };
      sandbox.window = sandbox;
      vm.createContext(sandbox);
      vm.runInContext(pageScript, sandbox, { filename: "page-script.js" });
      return { ctx: sandbox, doc: document, rec };
    })();
    ok(tp3.doc.getElementById("bTheme").textContent === "🌙 Tema",
      "TEMA-WEB: pilihan 'light' tersimpan → label tombol 🌙 pas halaman dimuat",
      tp3.doc.getElementById("bTheme").textContent);
    tp3.doc.getElementById("bTheme").onclick();
    ok(tp3.ctx.localStorage.getItem("d2cat-theme") === "dark" &&
      tp3.doc.getElementById("bTheme").textContent === "☀️ Tema",
      "TEMA-WEB: ketuk tombol → pilihan berbalik ke 'dark' + label ☀️");

    // --- (a) CALL.HTML caller langsung: failover di 4 dtk ---
    async function failoverCallerCase(label, opts, behave) {
      const calleeName = "fo" + label + "peer" + stamp;
      const callerName = "fo" + label + "call" + stamp;
      const callee = new NodeClient(WSURL); await callee.opened;
      callee.send({ type: "register", username: calleeName, email: calleeName + "@test.local", password: "rahasia123" });
      await callee.waitFor((m) => m.type === "auth-ok", label + ": callee register");
      const reg = new NodeClient(WSURL); await reg.opened;
      reg.send({ type: "register", username: callerName, email: callerName + "@test.local", password: "rahasia123" });
      const auth = await reg.waitFor((m) => m.type === "auth-ok", label + ": caller register");
      reg.close();
      const cfgObj = { ws: WSURL, token: auth.token, peer: calleeName, mode: "voice", role: "caller", me: callerName };
      if (opts.relay) cfgObj.relay = true;
      const cp = mkCallPage(callScript, cfgObj, "", HOST, { fakeTimers: true, recWs: true });
      const T = cp.timers;
      const offer1 = await callee.waitFor(
        (m) => m.type === "call-offer" && m.from === callerName && !(m.payload && m.payload.failoverTcp),
        label + ": offer awal");
      ok(!!offer1, label + ": offer awal (bukan failover) terkirim");
      const pc1 = cp.rec.pcs[0];
      ok(!!pc1, label + ": PC pertama terbentuk");
      await behave(cp, T, pc1, callee, callerName);
      callee.close();
      return cp;
    }

    // jalur macet: connecting tidak pernah jadi connected.
    // v0.3.16: urutan eskalasi yang benar — diam di 4 dtk (timer
    // v0.3.14 dicabut), restart dini 8 dtk di PC yang sama
    // (v0.3.13), failover HANYA pas PC mencapai "failed".
    {
      const cp = await failoverCallerCase("FO1", {}, async (cp, T, pc1, callee) => {
        ok(pc1.cfg.iceTransportPolicy !== "relay", "FO-CALLHTML: PC pertama mode langsung (policy bukan relay)");
        const restartCount = () => callee.inbox.filter((m) => m.type === "call-offer" && m.payload && m.payload.restart === true && !m.payload.failoverTcp).length;
        pc1.connectionState = "connecting"; pc1.iceConnectionState = "checking";
        pc1.onconnectionstatechange();
        T.advance(4001);
        await sleep(200);
        ok(cp.rec.pcs.length === 1, "FO-CALLHTML: di 4 dtk TIDAK ada PC baru (timer failover v0.3.14 dicabut)", "pcs=" + cp.rec.pcs.length);
        ok(!callee.inbox.some((m) => m.type === "call-offer" && m.payload && m.payload.failoverTcp),
          "FO-CALLHTML: di 4 dtk TIDAK ada offer failover (negosiasi sehat tidak dibunuh)");
        T.advance(4000);
        const rOff = await callee.waitFor(
          (m) => m.type === "call-offer" && m.payload && m.payload.restart === true && !m.payload.failoverTcp,
          "fo1: offer restart dini 8 dtk");
        ok(!!rOff && restartCount() === 1, "FO-CALLHTML: restart dini 8 dtk menembak di PC yang sama (tulang punggung v0.3.13)");
        ok(cp.rec.pcs.length === 1, "FO-CALLHTML: restart dini TIDAK membangun PC baru");
        pc1.connectionState = "failed"; pc1.iceConnectionState = "failed";
        pc1.onconnectionstatechange();
        const fo = await callee.waitFor(
          (m) => m.type === "call-offer" && m.payload && m.payload.failoverTcp === true,
          "fo: offer failover sampai di peer");
        ok(fo.payload.restart === true, "FO-CALLHTML: offer failover membawa restart:true (tidak dibaca sebagai panggilan baru)");
        ok(cp.rec.pcs.length === 2, "FO-CALLHTML: PC dibangun ULANG sesudah failed (PC ke-2 lahir)", "pcs=" + cp.rec.pcs.length);
        ok(pc1.closedFlag === true, "FO-CALLHTML: PC lama ditutup");
        const pc2 = cp.rec.pcs[1];
        ok(pc2.cfg.iceTransportPolicy === "relay", "FO-CALLHTML: PC ke-2 iceTransportPolicy=relay");
        const k2 = iceKinds(pc2);
        ok(!k2.turnUdp && k2.turnTcp && k2.turns443 && !k2.stun,
          "FO-CALLHTML: PC ke-2 cuma TURN tcp/tls (nol udp, nol stun)", JSON.stringify(k2));
        ok(cp.rec.logs.some((l) => l.includes("FAILOVER TCP")), "FO-CALLHTML: Log mencatat FAILOVER TCP");
        ok(cp.doc.getElementById("state").textContent === "Jalur cepat gagal — beralih ke TCP…",
          "FO-CALLHTML: baris status jujur tampil", cp.doc.getElementById("state").textContent);
        // Pasangan failover: PENELPON tetap menggerakkan restart
        // dini PC barunya (ambang relay 4 dtk) — tepat satu penggerak.
        const rcBefore = restartCount();
        pc2.connectionState = "connecting"; pc2.iceConnectionState = "checking";
        pc2.onconnectionstatechange();
        T.advance(4001);
        await waitFor(() => restartCount() > rcBefore, "fo1: restart dini PC failover");
        ok(restartCount() === rcBefore + 1, "FO-CALLHTML: PC failover penelpon mempersenjatai restart dini 4 dtk (satu penggerak)");
      });
    }
    // connected SEBELUM semua ambang → failover TIDAK boleh
    // menembak, bahkan sesudah jam melewati 8 dtk (restart dini)
    // dan 12 dtk (tali panjang failover v0.3.16).
    {
      await failoverCallerCase("FO2", {}, async (cp, T, pc1, callee) => {
        pc1.connectionState = "connecting"; pc1.iceConnectionState = "checking";
        pc1.onconnectionstatechange();
        T.advance(2000);
        pc1.connectionState = "connected"; pc1.iceConnectionState = "connected";
        pc1.onconnectionstatechange();
        T.advance(13000);
        await sleep(200);
        ok(cp.rec.pcs.length === 1, "FO-TEPAT: connected di 2 dtk → TIDAK ada PC ke-2 (failover batal)");
        ok(!callee.inbox.some((m) => m.type === "call-offer" && m.payload && m.payload.failoverTcp),
          "FO-TEPAT: TIDAK ada offer failover sesudah connected");
        ok(!cp.rec.logs.some((l) => l.includes("FAILOVER TCP")), "FO-TEPAT: Log bersih dari FAILOVER TCP");
      });
    }
    // mode relay: TIDAK ada bangun-ulang — restart dini 4 dtk
    // v0.3.13 di PC yang sama, persis seperti sebelumnya.
    {
      await failoverCallerCase("FO3", { relay: true }, async (cp, T, pc1, callee) => {
        ok(pc1.cfg.iceTransportPolicy === "relay", "FO-RELAY: PC pertama sudah relay (premis)");
        pc1.connectionState = "connecting"; pc1.iceConnectionState = "checking";
        pc1.onconnectionstatechange();
        T.advance(4001);
        const rOff = await callee.waitFor(
          (m) => m.type === "call-offer" && m.payload && m.payload.restart === true && !m.payload.failoverTcp,
          "fo-relay: offer restart dini");
        ok(!!rOff, "FO-RELAY: restart dini 4 dtk tetap menembak (perilaku v0.3.13 utuh)");
        ok(cp.rec.pcs.length === 1, "FO-RELAY: TIDAK ada PC ke-2 — failover tidak berlaku di mode relay");
        ok(!cp.rec.logs.some((l) => l.includes("FAILOVER TCP")), "FO-RELAY: Log bersih dari FAILOVER TCP");
        // v0.3.16: bahkan pas PC relay mencapai "failed", jalurnya
        // tetap ICE restart biasa v0.3.13 — cabang failover di
        // handler failed TIDAK menyentuh mode relay sama sekali.
        const rcRelay = () => callee.inbox.filter((m) => m.type === "call-offer" && m.payload && m.payload.restart === true && !m.payload.failoverTcp).length;
        const rcBefore = rcRelay();
        pc1.connectionState = "failed"; pc1.iceConnectionState = "failed";
        pc1.onconnectionstatechange();
        await waitFor(() => rcRelay() > rcBefore, "fo-relay: restart sesudah failed");
        ok(rcRelay() === rcBefore + 1, "FO-RELAY: PC failed di mode relay → ICE restart biasa (BUKAN failover)");
        ok(cp.rec.pcs.length === 1, "FO-RELAY: tetap TIDAK ada PC ke-2 sesudah failed");
        ok(!callee.inbox.some((m) => m.type === "call-offer" && m.payload && m.payload.failoverTcp),
          "FO-RELAY: NOL offer failover di mode relay, titik");
      });
    }
    // --- (b) CALL.HTML answerer: konvergen lewat offer failover ---
    {
      const ansName = "foans" + stamp;
      const peerName = "fopeer" + stamp;
      const ansReg = new NodeClient(WSURL); await ansReg.opened;
      ansReg.send({ type: "register", username: ansName, email: ansName + "@test.local", password: "rahasia123" });
      const ansAuth = await ansReg.waitFor((m) => m.type === "auth-ok", "fo-ans: register");
      ansReg.close();
      const peer = new NodeClient(WSURL); await peer.opened;
      peer.send({ type: "register", username: peerName, email: peerName + "@test.local", password: "rahasia123" });
      await peer.waitFor((m) => m.type === "auth-ok", "fo-ans: peer register");
      const offerPayload = { sdp: { type: "offer", sdp: "v=0 o=- 111 0 IN IP4 127.0.0.1" }, mode: "voice" };
      const ap = mkCallPage(callScript, {
        ws: WSURL, token: ansAuth.token, peer: peerName, mode: "voice", role: "answerer",
      }, JSON.stringify(offerPayload), HOST);
      await peer.waitFor((m) => m.type === "call-answer" && m.from === ansName, "fo-ans: answer awal");
      ok(ap.rec.pcs.length === 1, "FO-ANS: PC pertama terbentuk dari offer awal");
      const ansBefore = peer.inbox.filter((m) => m.type === "call-answer").length;
      peer.send({ type: "call-offer", to: ansName, payload: { sdp: { type: "offer", sdp: "v=0 o=- 222 0 IN IP4 127.0.0.1" }, mode: "voice", restart: true, failoverTcp: true } });
      await waitFor(
        () => peer.inbox.filter((m) => m.type === "call-answer").length > ansBefore,
        "fo-ans: answer failover sampai di peer");
      // answer kedua = jawaban dari PC hasil bangun-ulang
      await waitFor(() => ap.rec.answers >= 2, "fo-ans: createAnswer ke-2 (dari PC baru)");
      ok(ap.rec.pcs.length === 2, "FO-ANS: penerima MEMBANGUN ULANG PC-nya (konvergen)", "pcs=" + ap.rec.pcs.length);
      const pcA2 = ap.rec.pcs[1];
      ok(pcA2.cfg.iceTransportPolicy === "relay", "FO-ANS: PC ke-2 penerima iceTransportPolicy=relay");
      const kA = iceKinds(pcA2);
      ok(!kA.turnUdp && kA.turnTcp && kA.turns443 && !kA.stun,
        "FO-ANS: PC ke-2 penerima cuma TURN tcp/tls", JSON.stringify(kA));
      ok(ap.rec.logs.some((l) => l.includes("FAILOVER TCP")), "FO-ANS: Log penerima mencatat FAILOVER TCP");
      // v0.3.16: PC failover milik PENERIMA tidak mempersenjatai
      // restart dini — penelpon satu-satunya penggerak restart
      // pasangan failover (obat glare). Halaman ini timer ASLI:
      // tunggu melewati ambang relay 4 dtk, pastikan NOL offer
      // restart keluar dari penerima.
      const ansOffersBefore = peer.inbox.filter((m) => m.type === "call-offer" && m.from === ansName).length;
      pcA2.connectionState = "connecting"; pcA2.iceConnectionState = "checking";
      pcA2.onconnectionstatechange();
      await sleep(4600);
      ok(peer.inbox.filter((m) => m.type === "call-offer" && m.from === ansName).length === ansOffersBefore,
        "FO-ANS: penerima TIDAK menembak restart dini di PC failover (ditekan — penelpon yang menggerakkan)");
      ok(ap.rec.logs.some((l) => l.includes("restart dini penerima DITEKAN")),
        "FO-ANS: Log mencatat penekanan restart dini penerima");
      peer.close();
    }
    // --- (b2) v0.3.16: GLARE — offer peer tiba selagi offer
    // sendiri masih di udara (have-local-offer). Perfect
    // negotiation: penerima SOPAN (rollback lalu jawab), penelpon
    // TIDAK sopan (offer peer diabaikan). Tanpa ini, di browser
    // asli setRemoteDescription melempar dan offer peer hilang —
    // panggilan membusuk di "connecting".
    {
      // penerima sopan: rollback tercatat SEBELUM answer dibuat
      const ansName = "foglr" + stamp;
      const peerName = "foglp" + stamp;
      const ansReg = new NodeClient(WSURL); await ansReg.opened;
      ansReg.send({ type: "register", username: ansName, email: ansName + "@test.local", password: "rahasia123" });
      const ansAuth = await ansReg.waitFor((m) => m.type === "auth-ok", "glare-ans: register");
      ansReg.close();
      const peer = new NodeClient(WSURL); await peer.opened;
      peer.send({ type: "register", username: peerName, email: peerName + "@test.local", password: "rahasia123" });
      await peer.waitFor((m) => m.type === "auth-ok", "glare-ans: peer register");
      const offerPayload = { sdp: { type: "offer", sdp: "v=0 o=- 333 0 IN IP4 127.0.0.1" }, mode: "voice" };
      const ap = mkCallPage(callScript, {
        ws: WSURL, token: ansAuth.token, peer: peerName, mode: "voice", role: "answerer",
      }, JSON.stringify(offerPayload), HOST);
      await peer.waitFor((m) => m.type === "call-answer" && m.from === ansName, "glare-ans: answer awal");
      const pcA = ap.rec.pcs[0];
      const ldTypes = [];
      const origSLD = pcA.setLocalDescription.bind(pcA);
      pcA.setLocalDescription = (d) => { ldTypes.push(d && d.type); return origSLD(d); };
      pcA.signalingState = "have-local-offer";
      const ansBefore = peer.inbox.filter((m) => m.type === "call-answer").length;
      peer.send({ type: "call-offer", to: ansName, payload: { sdp: { type: "offer", sdp: "v=0 o=- 444 0 IN IP4 127.0.0.1" }, mode: "voice", restart: true } });
      await waitFor(
        () => peer.inbox.filter((m) => m.type === "call-answer").length > ansBefore,
        "glare-ans: answer sesudah rollback");
      ok(ldTypes[0] === "rollback", "FO-GLARE: penerima SOPAN — setLocalDescription pertama pas glare = rollback", ldTypes.join(","));
      ok(ldTypes.includes("answer"), "FO-GLARE: sesudah rollback penerima tetap MENJAWAB offer peer (offer tidak hilang)");
      ok(ap.rec.logs.some((l) => l.includes("glare")), "FO-GLARE: Log penerima mencatat glare");
      peer.close();
    }
    {
      // penelpon tidak sopan: offer peer diabaikan total
      await failoverCallerCase("FOGL", {}, async (cp, T, pc1, callee, callerName) => {
        pc1.signalingState = "have-local-offer";
        callee.send({ type: "call-offer", to: callerName, payload: { sdp: { type: "offer", sdp: "v=0 o=- 555 0 IN IP4 127.0.0.1" }, mode: "voice", restart: true } });
        await sleep(800);
        ok(!callee.inbox.some((m) => m.type === "call-answer" && m.from === callerName),
          "FO-GLARE: penelpon TIDAK menjawab offer peer pas glare (offer sendiri menang)");
        ok(cp.rec.logs.some((l) => l.includes("DIABAIKAN") && l.includes("glare")),
          "FO-GLARE: Log penelpon mencatat offer peer diabaikan (glare)");
      });
    }
    // --- (c) WEB: penelpon failover ±4 dtk + penerima konvergen ---
    {
      const A = "fowA" + stamp, B = "fowB" + stamp;
      const pa = mkWebPage(HOST, pageScript);
      const pb = mkWebPage(HOST, pageScript);
      await webRegister(pa, A);
      await webRegister(pb, B);
      pa.doc.getElementById("fDial").value = B;
      pa.doc.getElementById("bDialVoice").onclick();
      const incBox = await waitFor(() => {
        const box = pb.doc.getElementById("incoming");
        return box.children.length >= 3 ? box : null;
      }, "fow: B incoming tampil");
      const btnOk = incBox.children.find((c) => c.textContent === "Terima");
      btnOk.onclick();
      await waitFor(() => pa.ctx.pc && pa.ctx.pc.remoteDescription, "fow: A menerima answer");
      ok(pa.rec.pcs.length === 1 && pb.rec.pcs.length === 1, "FO-WEB: premis — satu PC per sisi, mode langsung");
      const pcA1 = pa.ctx.pc;
      pcA1.connectionState = "connecting";
      pcA1.onconnectionstatechange();
      // v0.3.16: timer failover 4 dtk DICABUT juga di web — lewati
      // 4,6 dtk dalam keadaan connecting, PC pertama WAJIB utuh.
      await sleep(4600);
      ok(pa.rec.pcs.length === 1, "FO-WEB: di ±4 dtk TIDAK ada PC ke-2 (timer failover v0.3.14 dicabut)");
      // PC terbukti mati → failover menembak dari cabang "failed"
      pcA1.connectionState = "failed";
      pcA1.onconnectionstatechange();
      const t0 = Date.now();
      await waitFor(() => pa.rec.pcs.length === 2, "fow: A membangun PC ke-2", 8000);
      const elapsed = Date.now() - t0;
      ok(elapsed < 8000, "FO-WEB: failover penelpon menembak dari state failed (bukan timer buta)", "elapsed=" + elapsed + "ms");
      const pcA2 = pa.rec.pcs[1];
      ok(pcA2.cfg.iceTransportPolicy === "relay", "FO-WEB: PC ke-2 penelpon iceTransportPolicy=relay");
      const kW = iceKinds(pcA2);
      ok(!kW.turnUdp && kW.turnTcp && kW.turns443 && !kW.stun,
        "FO-WEB: PC ke-2 penelpon cuma TURN tcp/tls", JSON.stringify(kW));
      ok(pcA1.closedFlag === true, "FO-WEB: PC lama penelpon ditutup");
      await waitFor(() => pb.rec.pcs.length === 2, "fow: B membangun PC ke-2", 8000);
      const pcB2 = pb.rec.pcs[1];
      ok(pcB2.cfg.iceTransportPolicy === "relay", "FO-WEB: PC ke-2 PENERIMA iceTransportPolicy=relay (konvergen dua sisi)");
      try { pa.ctx.ws.close(); pb.ctx.ws.close(); } catch (e) {}
    }
  }

  // ================= (12) v0.3.15: BALIK KAMERA =================
  // Perangkat media PALSU dua kamera (facingMode tercatat di
  // track): (a) jalur bahagia = replaceTrack, NOL renegosiasi,
  // track lama distop, mirror ngikutin facing; (b) kamera baru
  // SIBUK (NotReadableError) -> stop lama dulu -> ambil lagi ->
  // tetap mendarat; (c) gagal total non-sibuk -> kamera lama
  // UTUH, status "Ganti kamera gagal", panggilan TIDAK mati;
  // (d) ketukan ganda selama pergantian = no-op; (e) flip pas
  // kamera mati = facing diingat saja, perangkat tidak disentuh.
  {
    const calleeName = "flcallee" + stamp, callerName = "flcaller" + stamp;
    const callee = new NodeClient(WSURL); await callee.opened;
    callee.send({ type: "register", username: calleeName, email: calleeName + "@test.local", password: "rahasia123" });
    await callee.waitFor((m) => m.type === "auth-ok", "flip: callee register");
    const callerReg = new NodeClient(WSURL); await callerReg.opened;
    callerReg.send({ type: "register", username: callerName, email: callerName + "@test.local", password: "rahasia123" });
    const callerAuth = await callerReg.waitFor((m) => m.type === "auth-ok", "flip: caller register");
    callerReg.close();
    const cp = mkCallPage(callScript, {
      ws: WSURL, token: callerAuth.token, peer: calleeName, mode: "video", role: "caller",
    }, "", HOST);
    await callee.waitFor((m) => m.type === "call-offer" && m.from === callerName, "flip: offer awal terkirim");
    const pc = cp.rec.pcs[0];
    const vLocal = cp.doc.getElementById("vLocal");
    const btnFlip = cp.doc.getElementById("btnFlip");
    const offersBefore = cp.rec.offers;
    const sentOffersBefore = callee.inbox.filter((m) => m.type === "call-offer").length;
    const track0 = cp.ctx.localStream.getVideoTracks()[0];
    ok(track0.facingMode === "user", "FLIP: track awal kamera depan (facing=user)");
    ok(vLocal.style.transform === "scaleX(-1)", "FLIP: pratinjau depan mirrored (scaleX(-1))");

    // (a) jalur bahagia
    btnFlip.onclick();
    await waitFor(() => cp.ctx.localStream.getVideoTracks()[0].facingMode === "environment", "flip happy: track belakang terpasang");
    const trackBack = cp.ctx.localStream.getVideoTracks()[0];
    ok(cp.rec.replaceCalls.length === 1 && cp.rec.replaceCalls[0].to === trackBack && cp.rec.replaceCalls[0].from === track0,
      "FLIP happy: replaceTrack tepat sekali, dari track lama ke track baru");
    ok(cp.rec.offers === offersBefore && callee.inbox.filter((m) => m.type === "call-offer").length === sentOffersBefore,
      "FLIP happy: NOL renegosiasi (tidak ada offer baru)");
    ok(track0.stopped === true, "FLIP happy: track lama distop SESUDAH replaceTrack");
    ok(cp.ctx.facing === "environment" && vLocal.style.transform === "scaleX(1)",
      "FLIP happy: facing=environment + mirror lepas buat kamera belakang");
    ok(btnFlip.disabled === false, "FLIP happy: tombol aktif lagi");

    // (b) kamera baru sibuk -> jalur cadangan stop-dulu
    let busyN = 0;
    cp.rec.gumHook = (c) => {
      if (c.video && !c.audio) {
        busyN++;
        if (busyN === 1) { const e = new Error("device busy"); e.name = "NotReadableError"; return Promise.reject(e); }
      }
      return null;
    };
    btnFlip.onclick();
    await waitFor(() => cp.ctx.localStream.getVideoTracks()[0].facingMode === "user", "flip busy: tetap mendarat di kamera depan");
    ok(busyN === 2, "FLIP busy: getUserMedia 2x (sibuk -> stop lama -> ambil lagi)", "n=" + busyN);
    ok(trackBack.stopped === true, "FLIP busy: track lama distop di jalur cadangan");
    ok(cp.rec.replaceCalls.length === 2, "FLIP busy: replaceTrack ke-2 ke kamera depan");
    ok(cp.rec.logs.some((l) => l.includes("SIBUK")), "FLIP busy: Log mencatat jalur sibuk");
    ok(cp.ctx.facing === "user" && vLocal.style.transform === "scaleX(-1)",
      "FLIP busy: facing=user + mirror balik buat kamera depan");
    cp.rec.gumHook = null;

    // (c) gagal total (non-sibuk) -> kamera lama utuh
    cp.rec.gumHook = (c) => {
      if (c.video && !c.audio) { const e = new Error("denied"); e.name = "NotAllowedError"; return Promise.reject(e); }
      return null;
    };
    const trackUser = cp.ctx.localStream.getVideoTracks()[0];
    const replBefore = cp.rec.replaceCalls.length;
    btnFlip.onclick();
    await waitFor(() => cp.doc.getElementById("state").textContent === "Ganti kamera gagal", "flip gagal: status jujur tampil");
    ok(cp.ctx.facing === "user" && cp.ctx.localStream.getVideoTracks()[0] === trackUser && trackUser.stopped === false,
      "FLIP gagal: kamera lama UTUH (facing + track tidak berubah, tidak distop)");
    ok(cp.rec.replaceCalls.length === replBefore, "FLIP gagal: replaceTrack tidak ditembak");
    ok(cp.rec.logs.some((l) => l.includes("FLIP GAGAL") && l.includes("NotAllowedError")),
      "FLIP gagal: Log mencatat nama error-nya");
    ok(cp.rec.done === 0 && pc.closedFlag === false, "FLIP gagal: panggilan TIDAK mati");
    cp.rec.gumHook = null;

    // (d) ketukan ganda selama pergantian berlangsung
    let releaseFlip = null;
    cp.rec.gumHook = (c, mk) => {
      if (c.video && !c.audio) return new Promise((res) => { releaseFlip = () => res(mk(c)); });
      return null;
    };
    const gumBefore = cp.rec.gumCalls.length;
    btnFlip.onclick(); btnFlip.onclick();
    await sleep(150);
    ok(cp.rec.gumCalls.length === gumBefore + 1, "FLIP dobel: ketukan ke-2 diabaikan (satu pengambilan saja)",
      "gumCalls=" + (cp.rec.gumCalls.length - gumBefore));
    ok(btnFlip.disabled === true, "FLIP dobel: tombol nonaktif selama pergantian");
    releaseFlip();
    await waitFor(() => cp.ctx.localStream.getVideoTracks()[0].facingMode === "environment", "flip dobel: pergantian tunggal selesai");
    ok(cp.rec.replaceCalls.length === replBefore + 1, "FLIP dobel: tepat satu replaceTrack");
    ok(btnFlip.disabled === false, "FLIP dobel: tombol aktif lagi sesudah selesai");
    cp.rec.gumHook = null;

    // (e) flip pas kamera mati -> facing diingat saja
    cp.doc.getElementById("btnCam").onclick(); // camOff = true
    const gumBefore2 = cp.rec.gumCalls.length;
    btnFlip.onclick();
    await sleep(120);
    ok(cp.rec.gumCalls.length === gumBefore2, "FLIP camOff: perangkat TIDAK disentuh (nol getUserMedia)");
    ok(cp.ctx.facing === "user", "FLIP camOff: facing diingat buat nyala berikutnya (user)");
    ok(vLocal.style.transform === "scaleX(-1)", "FLIP camOff: mirror ngikutin facing ingatan");
    ok(cp.rec.logs.some((l) => l.includes("diingat")), "FLIP camOff: Log mencatat facing diingat");
    cp.doc.getElementById("btnCam").onclick(); // kamera nyala lagi
    callee.close();
  }

  // ================= (13) v0.3.19: CENTANG WEB (chat-ack/chat-read) ==
  // Frame chat-ack/chat-read yang dulu diabaikan klien web sekarang
  // diolah persis APK: pesan sendiri 🕐 (st 0) → ✓ antre (1) →
  // ✓✓ sampai (2) → ✓✓ biru dibaca (4), ⚠️ gagal (3). Asersi membaca
  // STATE entri (ctx.convs) DAN span centang yang benar-benar
  // tergambar di bubble (dicari per msgId baris).
  {
    const TA = "ticka" + stamp, TB = "tickb" + stamp;
    const store = mkLocalStorage();
    const pa = mkMediaPage(store);
    await webRegister(pa, TA);
    const $a = (id) => pa.doc.getElementById(id);
    const b = new NodeClient(WSURL); await b.opened;
    b.send({ type: "register", username: TB, email: TB + "@test.local", password: "rahasia123" });
    await b.waitFor((m) => m.type === "auth-ok", "centang: B register");
    const tickSpanOf = (page, mid) => {
      const row = page.doc.getElementById("chat").children.find((r) => r.msgId === mid);
      if (!row) return null;
      return allTags(row).find((t) => String(t.className || "").split(" ").includes("tick")) || null;
    };
    const entryOf = (page, user, mid) => {
      const c = page.ctx.convs[user];
      return c ? c.msgs.find((e) => e.id === mid) : null;
    };
    const sendFromPage = async (page, text) => {
      page.doc.getElementById("fMsg").value = text;
      page.doc.getElementById("bSend").onclick();
      const c = page.ctx.convs[TB];
      return c.msgs[c.msgs.length - 1];
    };

    // B kirim dulu biar percakapan ada di daftar A, lalu A MEMBUKA
    // percakapan → halaman wajib mengirim chat-read (cermin openChat).
    b.send({ type: "chat", to: TA, body: "pembuka " + stamp, id: "open-" + stamp });
    await waitFor(() => {
      const c = pa.ctx.convs[TB];
      return c && c.msgs.some((e) => e.id === "open-" + stamp) ? true : null;
    }, "centang: pesan pembuka B sampai di halaman A");
    ok(openConvOf(pa, TB), "CENTANG-WEB: percakapan B dibuka dari daftar");
    const rd = await b.waitFor((m) => m.type === "chat-read" && m.from === TA, "centang: B menerima chat-read dari halaman A");
    ok(!!rd, "CENTANG-WEB: membuka percakapan mengirim chat-read ke peer (cermin APK)");

    // --- delivered: B online → ack delivered → st 2 + ✓✓ tergambar ---
    const e1 = await sendFromPage(pa, "tes satu " + stamp);
    ok(typeof e1.st === "number", "CENTANG-WEB: pesan keluar lahir dengan status terlacak (🕐 st=0)", "st=" + e1.st);
    await b.waitFor((m) => m.type === "chat" && m.from === TA && m.id === e1.id, "centang: B menerima pesan A");
    await waitFor(() => entryOf(pa, TB, e1.id) && entryOf(pa, TB, e1.id).st === 2 ? true : null,
      "centang: ack delivered menaikkan st entri by id");
    ok(entryOf(pa, TB, e1.id).st === 2, "CENTANG-WEB: ack 'delivered' → st=2 di entri yang id-nya cocok");
    const ts1 = tickSpanOf(pa, e1.id);
    ok(!!ts1 && ts1.textContent === "✓✓" && !String(ts1.className).includes("rd"),
      "CENTANG-WEB: bubble tergambar ✓✓ (belum biru) sesudah ack delivered", ts1 && ts1.className);

    // --- pesan kedua: pencocokan id independen ---
    const e2 = await sendFromPage(pa, "tes dua " + stamp);
    await waitFor(() => entryOf(pa, TB, e2.id) && entryOf(pa, TB, e2.id).st === 2 ? true : null,
      "centang: ack pesan kedua");
    ok(entryOf(pa, TB, e2.id).st === 2 && entryOf(pa, TB, e1.id).st === 2,
      "CENTANG-WEB: ack kedua cocok ke pesannya sendiri, pesan pertama tidak berubah");

    // --- read: B membuka → chat-read → semua st 1/2 jadi 4 + biru ---
    b.send({ type: "chat-read", to: TA });
    await waitFor(() => entryOf(pa, TB, e1.id) && entryOf(pa, TB, e1.id).st === 4 ? true : null,
      "centang: chat-read membirukan");
    ok(entryOf(pa, TB, e1.id).st === 4 && entryOf(pa, TB, e2.id).st === 4,
      "CENTANG-WEB: chat-read → semua pesan terkirim jadi st=4");
    const ts2 = tickSpanOf(pa, e1.id);
    ok(!!ts2 && ts2.textContent === "✓✓" && String(ts2.className).includes("rd"),
      "CENTANG-WEB: bubble yang sudah tergambar berubah jadi ✓✓ BIRU secara live", ts2 && ts2.className);

    // --- centang juga hidup di metarow bubble media (entri sendiri) ---
    pa.ctx.convs[TB].msgs.push({ f: TA, b: "", me: true, ts: Date.now(), id: "medtick-" + stamp, st: 2, media: { id: "mx" + stamp, kind: "file", mime: "text/plain", size: 3, name: "a.txt", url: "http://127.0.0.1/x" } });
    pa.ctx.renderChat();
    const tsM = tickSpanOf(pa, "medtick-" + stamp);
    ok(!!tsM && tsM.textContent === "✓✓", "CENTANG-WEB: bubble media sendiri menampilkan ✓✓ di metarow");

    // --- queued: B offline → ack queued → st 1 + ✓ tunggal ---
    b.close();
    await sleep(600);
    const e3 = await sendFromPage(pa, "tes antre " + stamp);
    await waitFor(() => entryOf(pa, TB, e3.id) && entryOf(pa, TB, e3.id).st === 1 ? true : null,
      "centang: ack queued");
    ok(entryOf(pa, TB, e3.id).st === 1, "CENTANG-WEB: peer offline → ack 'queued' → st=1");
    const ts3 = tickSpanOf(pa, e3.id);
    ok(!!ts3 && ts3.textContent === "✓", "CENTANG-WEB: bubble antre tergambar ✓ tunggal");

    // --- error: tujuan tidak terdaftar → st 3 + ⚠️ ---
    const GH = "ghost" + stamp;
    pa.ctx.openConv(GH);
    $a("fMsg").value = "tes gagal " + stamp;
    $a("bSend").onclick();
    const cg = pa.ctx.convs[GH];
    const e4 = cg.msgs[cg.msgs.length - 1];
    await waitFor(() => entryOf(pa, GH, e4.id) && entryOf(pa, GH, e4.id).st === 3 ? true : null,
      "centang: ack error");
    ok(entryOf(pa, GH, e4.id).st === 3, "CENTANG-WEB: tujuan tak terdaftar → ack 'error' → st=3");
    const ts4 = tickSpanOf(pa, e4.id);
    ok(!!ts4 && ts4.textContent === "⚠️" && String(ts4.className).includes("er"),
      "CENTANG-WEB: bubble gagal tergambar ⚠️ merah");

    // --- persistensi + riwayat: st ikut tersimpan; entri warisan
    // tanpa st TIDAK digambar centangnya (jujur, tidak mengarang) ---
    const saved = JSON.parse(store.getItem("d2cat-convs-" + TA) || "{}");
    ok(saved[TB] && saved[TB].msgs.find((e) => e.id === e1.id).st === 4,
      "CENTANG-WEB: st persisten di localStorage (ikut saveConvs)");
    saved[TB].msgs.push({ f: TA, b: "warisan lama " + stamp, me: true, ts: Date.now() - 3600000, id: "legacy-" + stamp });
    store.setItem("d2cat-convs-" + TA, JSON.stringify(saved));
    const pa2 = mkMediaPage(store);
    await waitFor(() => pa2.ctx.me === TA, "centang: halaman kedua auto-login token");
    pa2.ctx.openConv(TB);
    const tsOld = tickSpanOf(pa2, e1.id);
    ok(!!tsOld && String(tsOld.className).includes("rd"),
      "CENTANG-WEB: riwayat termuat ulang tetap menggambar ✓✓ biru dari st tersimpan");
    const rowLegacy = pa2.doc.getElementById("chat").children.find((r) => r.msgId === "legacy-" + stamp);
    ok(!!rowLegacy && !allTags(rowLegacy).some((t) => String(t.className || "").split(" ").includes("tick")),
      "CENTANG-WEB: entri riwayat lama tanpa st → jam saja, TANPA centang karangan");

    // --- banner APK: di lingkungan tanpa UA mobile (harness) wajib
    // tetap tersembunyi dan tidak meledak ---
    ok($a("apkBanner").style.display !== "flex",
      "CENTANG-WEB: banner APK tidak tampil tanpa UA mobile (init aman)");
  }

  await mf.dispose();
  console.log(failures === 0 ? "\nALL HARNESS TESTS PASSED" : "\n" + failures + " HARNESS TEST(S) FAILED");
  process.exit(failures === 0 ? 0 : 1);
})().catch((e) => { console.error("FATAL", e); process.exit(1); });
