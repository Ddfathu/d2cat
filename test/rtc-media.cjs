// rtc-media.cjs — repro MEDIA d2cat: bukan cuma "connected", tapi
// BYTE AUDIO beneran ngalir atau nggak (inbound/outbound-rtp dari
// getStats, disampel berkala sesudah connected).
//
// Konteks vonis (2026-12-09 11:25): user ngetes pakai SATU HP —
// APK + web Chrome di HP yang sama, Smartfren yang sama → dua
// endpoint berbagi SATU IP publik/CGNAT. Topologi repro ini (dua
// halaman, satu proses Chromium, satu IP publik VPS) MENIRU persis
// keadaan itu. Relay OFF di HP-nya: nyambung + ADA SUARA → pipa
// audio/izin/AudioManager BERSIH; penyakitnya spesifik jalur media
// RELAY: ICE connected (pair relay↔relay/udp) tapi audio tidak
// ngalir. Skenario di sini memecah jalur relay itu:
//   S0 plain        relay OFF dua sisi (kontrol — harus ngalir)
//   S1 cfcf         relay ON, dua sisi HANYA Cloudflare TURN
//   S2 coturn       relay ON, dua sisi HANYA coturn VPS
//   S3 crossAB      caller coturn, callee Cloudflare
//   S4 crossBA      caller Cloudflare, callee coturn
//   S5 full         relay ON, daftar penuh (bentuk persis HP user
//                   11:20 — menang lewat ICE restart dini)
//   S6 nr-coturn    coturn saja + restart DITEKAN (uji coba salinan
//                   halaman): percobaan pertama selesai alami atau
//                   tidak, dan kalau selesai — audionya ngalir?
//   S7 nr-cf        sama, Cloudflare saja
//   S8 nr-full      sama, daftar penuh
//   S9 strict (v0.3.11) relay ON dua sisi, TANPA potongan CDP —
//                   daftar /api/turn ASLI penuh masuk halaman, dan
//                   filter ketat TCP DI HALAMAN yang memotongnya.
//                   Bukti yang dicari: kandidat lokal cuma
//                   relay/tcp, pasangan menang proto=tcp, audio
//                   ngalir dua arah.
// Filter TURN dilakukan via CDP Fetch interception pada /api/turn
// (kredensial ASLI dari server, dipotong per skenario di Node).
//
// Usage (di VPS): CHROME_BIN=~/rtc-test/chrome/chrome-headless-shell
//   WS_MODULE=~/rtc-test/app/ws CALL_HTML_PATH=~/rtc-test/app/call.html
//   node rtc-media.cjs [S0|S1|...|all]
const fs = require("fs");
const http = require("http");
const https = require("https");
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

// ---------- ambil /api/turn asli + potong per filter ----------
function fetchTurn(token) {
  return new Promise((resolve, reject) => {
    const req = https.request("https://d2cat.pages.dev/api/turn",
      { headers: { Authorization: "Bearer " + token } }, (r) => {
        let b = ""; r.on("data", (c) => (b += c));
        r.on("end", () => { try { resolve(JSON.parse(b)); } catch (e) { reject(e); } });
      });
    req.on("error", reject); req.end();
  });
}
function entryKind(e) {
  const us = Array.isArray(e.urls) ? e.urls : [e.urls];
  const s = us.join(" ");
  if (s.includes("vpnku.de5.net")) return "coturn";
  if (s.includes("cloudflare.com")) return "cf";
  return "other";
}
function filterTurn(full, filter) {
  if (!full || !Array.isArray(full.iceServers)) return full;
  if (filter === "full") return full;
  const keep = full.iceServers.filter((e) => entryKind(e) === filter || entryKind(e) === "other" && false);
  return { ok: true, iceServers: keep };
}

// ---------- klien WS "utama" (peran activity) ----------
class MainClient {
  constructor(name) {
    this.name = name; this.inbox = []; this.waiters = []; this.token = null; this.username = null;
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
    this.send({ type: "register", username: this.name, email: this.name + "@test.local", password: "rahasia-media" });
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

// ---------- driver CDP minimal (+ event handler buat Fetch) ----------
class Cdp {
  constructor(wsUrl) { this.ws = new WebSocket(wsUrl); this.seq = 0; this.pending = new Map(); this.handlers = new Map(); }
  async open() {
    await new Promise((res, rej) => { this.ws.on("open", res); this.ws.on("error", rej); });
    this.ws.on("message", (d) => {
      const m = JSON.parse(d.toString());
      if (m.id && this.pending.has(m.id)) { const p = this.pending.get(m.id); this.pending.delete(m.id); p(m); return; }
      if (m.method && this.handlers.has(m.method)) {
        for (const fn of this.handlers.get(m.method)) { try { fn(m.params, m.sessionId); } catch (e) {} }
      }
    });
  }
  on(method, fn) {
    if (!this.handlers.has(method)) this.handlers.set(method, []);
    this.handlers.get(method).push(fn);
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
// opts: { turnBody } → Fetch interception memotong /api/turn;
//       { noRestart:true } → tryIceRestart diganti stub sesudah muat.
async function openCallPage(browser, cfg, offerJson, opts) {
  opts = opts || {};
  const { cdp } = browser;
  const t = await cdp.send("Target.createTarget", { url: "about:blank" });
  const targetId = t.result.targetId;
  const att = await cdp.send("Target.attachToTarget", { targetId, flatten: true });
  const sid = att.result.sessionId;
  await cdp.send("Page.enable", {}, sid);
  await cdp.send("Runtime.enable", {}, sid);
  if (opts.turnBody) {
    await cdp.send("Fetch.enable", { patterns: [{ urlPattern: "*://d2cat.pages.dev/api/turn*" }] }, sid);
    cdp.on("Fetch.requestPaused", (p, s) => {
      if (s !== sid) return;
      const body = Buffer.from(JSON.stringify(opts.turnBody), "utf8").toString("base64");
      cdp.send("Fetch.fulfillRequest", {
        requestId: p.requestId, responseCode: 200,
        responseHeaders: [{ name: "Content-Type", value: "application/json" }],
        body,
      }, sid);
    });
  }
  const stub =
    "window.__logs=[];window.__done=false;" +
    "window.D2cat={cfg:function(){return " + JSON.stringify(JSON.stringify(cfg)) + ";}," +
    "offer:function(){return " + JSON.stringify(offerJson || "") + ";}," +
    "log:function(m){window.__logs.push(Date.now()+' '+m);}," +
    "done:function(){window.__done=true;window.__logs.push(Date.now()+' DONE() dipanggil');}," +
    "setSpeaker:function(){}};";
  await cdp.send("Page.addScriptToEvaluateOnNewDocument", { source: stub }, sid);
  await cdp.send("Page.navigate", { url: "http://127.0.0.1:8899/call.html" }, sid);
  if (opts.noRestart) {
    // Timpa tryIceRestart global berkali-kali di awal (declaration
    // halaman memasangnya pas muat; assignment ini menang karena
    // semua pemanggil menyelesaikannya lewat scope global).
    for (let i = 0; i < 6; i++) {
      await evalJs(browser, sid,
        "window.tryIceRestart=function(w){ try{ L('RESTART DITEKAN-TES sebab='+w); }catch(e){} }; 'ok'");
      await sleep(600);
    }
  }
  return { sid, targetId };
}
async function evalJs(browser, sid, expr, awaitPromise) {
  const r = await browser.cdp.send("Runtime.evaluate",
    { expression: expr, returnByValue: true, awaitPromise: !!awaitPromise }, sid);
  if (r.result && r.result.exceptionDetails) return null;
  return r.result && r.result.result ? r.result.result.value : null;
}
async function readLogs(browser, sid) {
  const v = await evalJs(browser, sid, "(window.__logs||[]).slice()");
  return Array.isArray(v) ? v : [];
}
const STATS_EXPR =
  "(async()=>{ try{ if(typeof pc==='undefined'||!pc) return null;" +
  " const rep=await pc.getStats(); let ao=0,ai=0;" +
  " rep.forEach(function(s){ const k=s.kind||s.mediaType;" +
  "  if(s.type==='outbound-rtp'&&k==='audio') ao+=s.bytesSent||0;" +
  "  if(s.type==='inbound-rtp'&&k==='audio') ai+=s.bytesReceived||0; });" +
  " return {ao:ao,ai:ai,cs:pc.connectionState,ice:pc.iceConnectionState}; }catch(e){ return {err:String(e)} } })()";
async function sampleStats(browser, sid) {
  return evalJs(browser, sid, STATS_EXPR, true);
}

// ---------- satu run ----------
async function runCall(label, opt) {
  console.log("\n================ RUN " + label + " — " + JSON.stringify(opt) + " ================");
  const stamp = Date.now().toString(36) + Math.floor(Math.random() * 999);
  const nameA = "medA" + stamp, nameB = "medB" + stamp;
  const a = new MainClient(nameA), b = new MainClient(nameB);
  await a.connectRegister(); await b.connectRegister();
  console.log("akun: caller=@" + a.username + " callee=@" + b.username);
  // Kredensial TURN asli per akun → dipotong per skenario.
  const turnA = await fetchTurn(a.token).catch(() => null);
  const turnB = await fetchTurn(b.token).catch(() => null);
  const bodyA = opt.filterA ? filterTurn(turnA, opt.filterA) : null;
  const bodyB = opt.filterB ? filterTurn(turnB, opt.filterB) : null;
  if (bodyA) console.log("caller /api/turn dipotong → " + bodyA.iceServers.map((e) => entryKind(e) + ":" + (Array.isArray(e.urls) ? e.urls.length : 1)).join(", "));
  if (bodyB) console.log("callee /api/turn dipotong → " + bodyB.iceServers.map((e) => entryKind(e) + ":" + (Array.isArray(e.urls) ? e.urls.length : 1)).join(", "));

  a.send({ type: "call-start", to: b.username, mode: "voice" });
  const okMsg = await a.waitFor((m) => m.type === "call-ok" || m.type === "call-failed", 10000, "call-ok");
  console.log("call-start → " + okMsg.type + (okMsg.reason ? "/" + okMsg.reason : ""));
  if (okMsg.type !== "call-ok") throw new Error("call-start gagal");

  const portA = 9300 + Math.floor(Math.random() * 200);
  const br = await launchBrowser(portA, "/tmp/rtcmed-prof-" + stamp);
  try {
    const cfgA = { ws: WS_URL, token: a.token, me: a.username, peer: b.username, mode: "voice", role: "caller", relay: !!opt.relayA };
    const pageA = await openCallPage(br, cfgA, "", { turnBody: bodyA, noRestart: !!opt.noRestart });
    let offerFrame;
    try {
      offerFrame = await b.waitFor((m) => m.type === "call-offer" && m.from === a.username, 45000, "offer sampai di B");
    } catch (e) {
      console.log("--- Log halaman A (offer tidak sampai) ---");
      for (const l of await readLogs(br, pageA.sid)) console.log("  " + l.slice(14));
      throw e;
    }
    const cfgB = { ws: WS_URL, token: b.token, me: b.username, peer: a.username, mode: "voice", role: "answerer", relay: !!opt.relayB };
    const pageB = await openCallPage(br, cfgB, JSON.stringify(offerFrame.payload), { turnBody: bodyB, noRestart: !!opt.noRestart });

    // tunggu connected dua sisi (maks 100 dtk)
    const t0 = Date.now();
    let connAt = 0;
    while (Date.now() - t0 < 100000) {
      const sa = await sampleStats(br, pageA.sid);
      const sb = await sampleStats(br, pageB.sid);
      if (sa && sb && sa.cs === "connected" && sb.cs === "connected") { connAt = Date.now(); break; }
      const logsA = await readLogs(br, pageA.sid);
      if (logsA.some((l) => l.includes("PANGGILAN PUTUS"))) break;
      await sleep(1000);
    }
    console.log("connected dua sisi: " + (connAt ? ((connAt - t0) / 1000).toFixed(1) + " dtk sesudah halaman B dibuka" : "TIDAK"));
    // sampel byte audio: 5x tiap 5 dtk
    const samplesA = [], samplesB = [];
    for (let i = 0; i < 5; i++) {
      const sa = await sampleStats(br, pageA.sid);
      const sb = await sampleStats(br, pageB.sid);
      samplesA.push(sa); samplesB.push(sb);
      console.log("  sampel " + i + " A=" + JSON.stringify(sa) + " B=" + JSON.stringify(sb));
      if (i < 4) await sleep(5000);
    }
    const growth = (arr, key) => {
      const vals = arr.filter((s) => s && typeof s[key] === "number");
      if (vals.length < 2) return null;
      return vals[vals.length - 1][key] - vals[0][key];
    };
    const g = {
      aOut: growth(samplesA, "ao"), aIn: growth(samplesA, "ai"),
      bOut: growth(samplesB, "ao"), bIn: growth(samplesB, "ai"),
    };
    const logsA = await readLogs(br, pageA.sid);
    const logsB = await readLogs(br, pageB.sid);
    const proof = (logs) => logs.filter((l) =>
      l.includes("mode TCP ketat") || l.includes("iceServers siap") || l.includes("penggalian kandidat lokal SELESAI")
    ).map((l) => l.slice(14));
    console.log("bukti filter A: " + JSON.stringify(proof(logsA)));
    console.log("bukti filter B: " + JSON.stringify(proof(logsB)));
    const pairA = logsA.filter((l) => l.includes("PASANGAN KANDIDAT")).map((l) => l.slice(14));
    const pairB = logsB.filter((l) => l.includes("PASANGAN KANDIDAT")).map((l) => l.slice(14));
    const restarts = logsA.concat(logsB).filter((l) => l.includes("ICE RESTART #") || l.includes("RESTART DITEKAN-TES")).map((l) => l.slice(14));
    console.log("--- HASIL RUN " + label + " ---");
    console.log("pasangan A: " + JSON.stringify(pairA));
    console.log("pasangan B: " + JSON.stringify(pairB));
    console.log("restart: " + JSON.stringify(restarts));
    console.log("pertumbuhan byte audio (±20 dtk): A out=" + g.aOut + " in=" + g.aIn + " | B out=" + g.bOut + " in=" + g.bIn);
    const flows = (x, y) => (x != null && y != null && x > 1000 && y > 1000) ? "NGALIR" : "MATI/SEPI";
    console.log("A→B: " + flows(g.aOut, g.bIn) + " | B→A: " + flows(g.bOut, g.aIn));
    console.log("--- Log halaman A ---"); for (const l of logsA) console.log("  " + l.slice(14));
    console.log("--- Log halaman B ---"); for (const l of logsB) console.log("  " + l.slice(14));
    return { label, conn: !!connAt, g, pairA, pairB, restarts: restarts.length };
  } finally {
    try { br.proc.kill("SIGKILL"); } catch (e) {}
    a.close(); b.close();
  }
}

const SCEN = {
  S0: { relayA: false, relayB: false },
  S1: { relayA: true, relayB: true, filterA: "cf", filterB: "cf" },
  S2: { relayA: true, relayB: true, filterA: "coturn", filterB: "coturn" },
  S3: { relayA: true, relayB: true, filterA: "coturn", filterB: "cf" },
  S4: { relayA: true, relayB: true, filterA: "cf", filterB: "coturn" },
  S5: { relayA: true, relayB: true, filterA: "full", filterB: "full" },
  S6: { relayA: true, relayB: true, filterA: "coturn", filterB: "coturn", noRestart: true },
  S7: { relayA: true, relayB: true, filterA: "cf", filterB: "cf", noRestart: true },
  S8: { relayA: true, relayB: true, filterA: "full", filterB: "full", noRestart: true },
  S9: { relayA: true, relayB: true },
};

(async () => {
  await new Promise((r) => pageServer.listen(8899, "127.0.0.1", r));
  const which = (process.argv[2] || "all").toUpperCase();
  const keys = which === "ALL" ? Object.keys(SCEN) : [which];
  const results = [];
  for (const k of keys) {
    try { results.push(await runCall(k, SCEN[k])); }
    catch (e) { console.log("RUN " + k + " GAGAL: " + (e && e.message)); results.push({ label: k, conn: false, g: {}, restarts: -1 }); }
  }
  console.log("\n=== RINGKASAN MEDIA ===");
  for (const r of results) {
    const f = (x, y) => (x != null && y != null && x > 1000 && y > 1000) ? "NGALIR" : "MATI";
    console.log(r.label + ": connected=" + (r.conn ? "ya" : "TIDAK") + " restart=" + r.restarts +
      " A→B=" + f(r.g && r.g.aOut, r.g && r.g.bIn) + " (out " + (r.g && r.g.aOut) + " / in " + (r.g && r.g.bIn) + ")" +
      " B→A=" + f(r.g && r.g.bOut, r.g && r.g.aIn) + " (out " + (r.g && r.g.bOut) + " / in " + (r.g && r.g.aIn) + ")");
  }
  pageServer.close();
  process.exit(0);
})();
