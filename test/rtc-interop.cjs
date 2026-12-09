// rtc-interop.cjs — repro interop WebRTC d2cat dengan RTC ASLI:
// dua instance Chromium headless menjalankan call.html ASLI
// (aset APK) melawan server LIVE, ditengahi socket "utama" Node
// yang meniru peran activity (call-start dari penelepon; offer
// dititipkan ke bridge penerima — persis alur APK).
//
// Yang diukur per run: kandidat lokal dua sisi (dari Log halaman
// sendiri), error alokasi TURN (onicecandidateerror), waktu dari
// OFFER terkirim → connectionState=connected di dua sisi, dan
// pasangan kandidat pemenang (baris PASANGAN KANDIDAT halaman).
//
// Batasan lingkungan VM ini (jujur, tercatat di laporan): UDP
// keluar diblokir OS (EPERM) → kandidat host/srflx dan TURN-UDP
// tidak bisa terbentuk di sini; yang teruji adalah alokasi TURN
// TCP/TLS + pasangan relay↔relay — jalur penentu buat mode relay.
// Pasangan relay↔srflx cuma bisa divonis dari Log HP (makanya
// v0.3.9 mencatat kandidat per-baris).
//
// Usage: node rtc-interop.cjs [A|B|C|all]
//   A: penelepon relay ON,  penerima relay OFF  (skenario HP user)
//   B: dua sisi relay OFF (baseline)
//   C: dua sisi relay ON
const fs = require("fs");
const http = require("http");
const { spawn } = require("child_process");
const WebSocket = require(process.env.WS_MODULE || "/home/hatch/workspace/cfwv2ray-fix/test-blank/node_modules/ws");

const CHROME = process.env.CHROME_BIN ||
  "/home/hatch/workspace/cloudbrowser/browsers/chrome-headless-shell/linux-158.0.8127.107/chrome-headless-shell-linux64/chrome-headless-shell";
const CALL_HTML = fs.readFileSync(process.env.CALL_HTML_PATH || "/home/hatch/workspace/wacall/app/assets/call.html", "utf8");
const WS_URL = "wss://d2cat.pages.dev/ws";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---------- server HTTP lokal buat call.html ----------
const pageServer = http.createServer((req, res) => {
  res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
  res.end(CALL_HTML);
});

// ---------- klien WS "utama" (peran activity) ----------
class MainClient {
  constructor(name) {
    this.name = name;
    this.inbox = [];
    this.waiters = [];
    this.token = null;
    this.username = null;
  }
  async connectRegister() {
    this.ws = new WebSocket(WS_URL);
    this.ws.on("message", (d) => {
      let m; try { m = JSON.parse(d.toString()); } catch (e) { return; }
      this.inbox.push(m);
      this.waiters = this.waiters.filter((w) => !w(m));
    });
    await new Promise((res, rej) => { this.ws.on("open", res); this.ws.on("error", rej); });
    this.pingInt = setInterval(() => { try { this.ws.send(JSON.stringify({ type: "ping" })); } catch (e) {} }, 20000);
    this.send({ type: "register", username: this.name, email: this.name + "@test.local", password: "rahasia-interop" });
    const ok = await this.waitFor((m) => m.type === "auth-ok", 10000, "register " + this.name);
    this.token = ok.token; this.username = ok.username;
    return ok;
  }
  send(o) { this.ws.send(JSON.stringify(o)); }
  waitFor(fn, timeout, label) {
    return new Promise((resolve, reject) => {
      const hit = this.inbox.find(fn);
      if (hit) return resolve(hit);
      const w = (m) => { if (fn(m)) { clearTimeout(t); resolve(m); return true; } return false; };
      const t = setTimeout(() => reject(new Error("timeout: " + label)), timeout || 10000);
      this.waiters.push(w);
    });
  }
  close() { clearInterval(this.pingInt); try { this.ws.close(); } catch (e) {} }
}

// ---------- driver CDP minimal ----------
class Cdp {
  constructor(wsUrl) { this.ws = new WebSocket(wsUrl); this.seq = 0; this.pending = new Map(); this.sessions = new Map(); }
  async open() {
    await new Promise((res, rej) => { this.ws.on("open", res); this.ws.on("error", rej); });
    this.ws.on("message", (d) => {
      const m = JSON.parse(d.toString());
      if (m.id && this.pending.has(m.id)) { const p = this.pending.get(m.id); this.pending.delete(m.id); p(m); }
    });
  }
  send(method, params, sessionId) {
    const id = ++this.seq;
    const msg = { id, method, params: params || {} };
    if (sessionId) msg.sessionId = sessionId;
    return new Promise((resolve) => { this.pending.set(id, resolve); this.ws.send(JSON.stringify(msg)); });
  }
}
async function launchBrowser(port, profileDir) {
  const args = [
    "--no-sandbox", "--disable-gpu", "--mute-audio",
    // VM ini menyuntikkan proxy egress lewat env; Chromium yang
    // memakainya ditolak proxy itu (ERR_CONNECTION_REFUSED di
    // CONNECT). Node/ws mengabaikan env proxy dan konek langsung
    // ke fabric fake-IP — Chromium harus disuruh begitu juga.
    "--no-proxy-server", "--disable-dev-shm-usage", "--disable-extensions",
    "--use-fake-device-for-media-stream", "--use-fake-ui-for-media-stream",
    "--autoplay-policy=no-user-gesture-required",
    "--disable-web-security", "--allow-insecure-localhost",
    "--remote-debugging-port=" + port, "--user-data-dir=" + profileDir,
    "about:blank",
  ];
  const cleanEnv = { ...process.env };
  for (const k of Object.keys(cleanEnv)) if (/proxy/i.test(k)) delete cleanEnv[k];
  const proc = spawn(CHROME, args, { stdio: ["ignore", "pipe", "pipe"], env: cleanEnv });
  proc.stderr.on("data", () => {});
  // tunggu endpoint debugging
  let version = null;
  for (let i = 0; i < 60 && !version; i++) {
    try {
      version = await new Promise((res, rej) => {
        http.get("http://127.0.0.1:" + port + "/json/version", (r) => {
          let b = ""; r.on("data", (c) => (b += c)); r.on("end", () => { try { res(JSON.parse(b)); } catch (e) { rej(e); } });
        }).on("error", rej);
      });
    } catch (e) { await sleep(500); }
  }
  if (!version) throw new Error("chromium tidak membuka port debug " + port);
  const cdp = new Cdp(version.webSocketDebuggerUrl);
  await cdp.open();
  return { proc, cdp };
}
async function openCallPage(browser, cfg, offerJson) {
  const { cdp } = browser;
  const t = await cdp.send("Target.createTarget", { url: "about:blank" });
  const targetId = t.result.targetId;
  const att = await cdp.send("Target.attachToTarget", { targetId, flatten: true });
  const sid = att.result.sessionId;
  await cdp.send("Page.enable", {}, sid);
  await cdp.send("Runtime.enable", {}, sid);
  const stub =
    "window.__logs=[];window.__done=false;" +
    "window.D2cat={cfg:function(){return " + JSON.stringify(JSON.stringify(cfg)) + ";}," +
    "offer:function(){return " + JSON.stringify(offerJson || "") + ";}," +
    "log:function(m){window.__logs.push(Date.now()+' '+m);}," +
    "done:function(){window.__done=true;window.__logs.push(Date.now()+' DONE() dipanggil');}," +
    "setSpeaker:function(){}};";
  await cdp.send("Page.addScriptToEvaluateOnNewDocument", { source: stub }, sid);
  await cdp.send("Page.navigate", { url: "http://127.0.0.1:8899/call.html" }, sid);
  return { sid, targetId };
}
async function evalJs(browser, sid, expr) {
  const r = await browser.cdp.send("Runtime.evaluate", { expression: expr, returnByValue: true }, sid);
  if (r.result && r.result.exceptionDetails) return null;
  return r.result && r.result.result ? r.result.result.value : null;
}
async function readLogs(browser, sid) {
  const v = await evalJs(browser, sid, "(window.__logs||[]).slice()");
  return Array.isArray(v) ? v : [];
}

// ---------- satu run panggilan ----------
async function runCall(label, relayCaller, relayCallee) {
  console.log("\n================ RUN " + label + " — caller relay=" + relayCaller + " callee relay=" + relayCallee + " ================");
  const stamp = Date.now().toString(36) + Math.floor(Math.random() * 999);
  const nameA = "rtcA" + stamp, nameB = "rtcB" + stamp;
  const a = new MainClient(nameA), b = new MainClient(nameB);
  await a.connectRegister(); await b.connectRegister();
  console.log("akun: caller=@" + a.username + " callee=@" + b.username);

  a.send({ type: "call-start", to: b.username, mode: "voice" });
  const okMsg = await a.waitFor((m) => m.type === "call-ok" || m.type === "call-failed", 10000, "call-ok");
  console.log("call-start → " + okMsg.type + (okMsg.reason ? "/" + okMsg.reason : ""));
  if (okMsg.type !== "call-ok") throw new Error("call-start gagal");

  // SATU proses browser, DUA target/halaman — tuan rumah uji ini
  // (VPS user, RAM 908 MB) tidak kuat dua proses Chromium; dua
  // renderer dalam satu proses jauh lebih ringan dan RTC-nya tetap
  // asli per-halaman.
  const portA = 9300 + Math.floor(Math.random() * 200);
  const brA = await launchBrowser(portA, "/tmp/rtc-prof-" + stamp);
  const brB = brA;
  try {
    const cfgA = { ws: WS_URL, token: a.token, me: a.username, peer: b.username, mode: "voice", role: "caller", relay: relayCaller };
    const pageA = await openCallPage(brA, cfgA, "");
    // offer dari halaman A sampai ke socket utama B → titipkan ke bridge B
    let offerFrame;
    try {
      offerFrame = await b.waitFor((m) => m.type === "call-offer" && m.from === a.username, 45000, "offer sampai di B");
    } catch (e) {
      console.log("--- Log halaman A (offer tidak sampai) ---");
      for (const l of await readLogs(brA, pageA.sid)) console.log("  " + l.slice(14));
      const rtc = await evalJs(brA, pageA.sid, "typeof RTCPeerConnection");
      console.log("typeof RTCPeerConnection di halaman A: " + rtc);
      throw e;
    }
    console.log("offer A→B sampai di socket utama B; membuka halaman B (answerer)");
    const cfgB = { ws: WS_URL, token: b.token, me: b.username, peer: a.username, mode: "voice", role: "answerer", relay: relayCallee };
    const pageB = await openCallPage(brB, cfgB, JSON.stringify(offerFrame.payload));

    const t0 = Date.now();
    let connA = 0, connB = 0, logsA = [], logsB = [];
    while (Date.now() - t0 < 75000) {
      logsA = await readLogs(brA, pageA.sid);
      logsB = await readLogs(brB, pageB.sid);
      const find = (logs, s) => logs.find((l) => l.includes(s));
      const ca = find(logsA, "pc connectionState: connected");
      const cb = find(logsB, "pc connectionState: connected");
      if (ca && !connA) connA = parseInt(ca.split(" ")[0], 10);
      if (cb && !connB) connB = parseInt(cb.split(" ")[0], 10);
      if (connA && connB) break;
      if (logsA.some((l) => l.includes("PANGGILAN PUTUS")) || logsB.some((l) => l.includes("PANGGILAN PUTUS"))) break;
      await sleep(700);
    }
    const offerLine = logsA.find((l) => l.includes("OFFER TERKIRIM"));
    const tOffer = offerLine ? parseInt(offerLine.split(" ")[0], 10) : 0;
    const dump = (tag, logs) => {
      console.log("--- Log halaman " + tag + " ---");
      for (const l of logs) console.log("  " + l.slice(14));
    };
    dump("A (caller)", logsA);
    dump("B (callee)", logsB);
    console.log("--- HASIL RUN " + label + " ---");
    console.log("caller connected: " + (connA ? ((connA - tOffer) / 1000).toFixed(1) + " dtk sesudah offer" : "TIDAK"));
    console.log("callee connected: " + (connB ? ((connB - tOffer) / 1000).toFixed(1) + " dtk sesudah offer" : "TIDAK"));
    return { connA: connA ? (connA - tOffer) / 1000 : null, connB: connB ? (connB - tOffer) / 1000 : null, logsA, logsB };
  } finally {
    try { brA.proc.kill("SIGKILL"); } catch (e) {}
    a.close(); b.close();
  }
}

(async () => {
  await new Promise((r) => pageServer.listen(8899, "127.0.0.1", r));
  const which = (process.argv[2] || "all").toUpperCase();
  const results = {};
  try {
    if (which === "A" || which === "ALL") results.A = await runCall("A", true, false);
    if (which === "B" || which === "ALL") results.B = await runCall("B", false, false);
    if (which === "C" || which === "ALL") results.C = await runCall("C", true, true);
  } catch (e) {
    console.log("RUN GAGAL: " + (e && e.message));
  }
  console.log("\n=== RINGKASAN INTEROP ===");
  for (const k of Object.keys(results)) {
    const r = results[k];
    console.log(k + ": caller=" + (r.connA == null ? "TIDAK NYAMBUNG" : r.connA.toFixed(1) + "s") +
      " callee=" + (r.connB == null ? "TIDAK NYAMBUNG" : r.connB.toFixed(1) + "s"));
  }
  pageServer.close();
  process.exit(0);
})();
