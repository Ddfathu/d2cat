// rtc-bind.cjs — repro IKATAN TRACK (v0.3.12): "connected, byte
// ngalir, tapi bisu" — tersangka: sesudah ICE-restart, track remote
// yang hidup di receiver PC BERBEDA dari track yang terikat di
// elemen <audio> aRemote (elemen masih megang track pra-restart
// yang mati/senyap), sementara getStats — diukur di receiver yang
// sekarang — melaporkan byte tumbuh sehat.
//
// Buat dua skenario (dua halaman call.html asli, server LIVE, satu
// IP publik — topologi persis HP user):
//   BIND-RELAY  relay ON dua sisi (menang lewat restart dini)
//   BIND-CTRL   relay OFF dua sisi (kontrol, menang tanpa restart)
// sesudah connected + byte inbound terbukti tumbuh, di KEDUA
// halaman diperiksa:
//   (a) id track elemen (aRemote.srcObject) vs id track receiver
//       yang inbound-rtp-nya tumbuh (trackIdentifier) — sama/beda;
//   (b) muted/enabled/readyState track terikat;
//   (c) ENERGI audio beneran di elemen: MediaStreamSource dari
//       stream elemen → AnalyserNode, peak/RMS selama 3 dtk (media
//       palsu = nada → energi harus jelas bukan nol). Kalau track
//       terikat ≠ track tumbuh, energi track receiver juga diukur
//       buat perbandingan;
//   (d) currentTime elemen maju atau mandek + readyState elemen.
// Plus audioLevel inbound dari getStats (energi versi receiver).
//
// Usage (di VPS): CHROME_BIN=~/rtc-test/chrome/chrome-headless-shell
//   WS_MODULE=~/rtc-test/app/ws CALL_HTML_PATH=~/rtc-test/app/call.html
//   node rtc-bind.cjs [RELAY|CTRL|all]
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

const pageServer = http.createServer((req, res) => {
  res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
  res.end(CALL_HTML);
});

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
    this.send({ type: "register", username: this.name, email: this.name + "@test.local", password: "rahasia-bind" });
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
    "--no-sandbox", "--disable-gpu",
    "--no-proxy-server", "--disable-dev-shm-usage", "--disable-extensions",
    "--use-fake-device-for-media-stream", "--use-fake-ui-for-media-stream",
    "--autoplay-policy=no-user-gesture-required",
    "--disable-web-security", "--allow-insecure-localhost",
    "--remote-debugging-port=" + port, "--user-data-dir=" + profileDir,
    "about:blank",
  ];
  if (!process.env.KEEP_MUTE) args.splice(2, 0, "--mute-audio");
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
async function evalJs(browser, sid, expr, awaitPromise) {
  const r = await browser.cdp.send("Runtime.evaluate",
    { expression: expr, returnByValue: true, awaitPromise: !!awaitPromise }, sid);
  if (r.result && r.result.exceptionDetails) {
    return { __evalErr: (r.result.exceptionDetails.exception && r.result.exceptionDetails.exception.description) || "?" };
  }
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

// ---- instrumen ikatan + energi (diinjeksi ke halaman uji) ----
const HELPERS = `
window.__bindInspect = async function(){
  const out={};
  try{
    const rcvs = pc.getReceivers().filter(r=>r.track && r.track.kind==='audio');
    out.receivers = rcvs.map(r=>({id:r.track.id, muted:r.track.muted, enabled:r.track.enabled, readyState:r.track.readyState}));
    const rep = await pc.getStats();
    let best=null;
    rep.forEach(s=>{ const k=s.kind||s.mediaType; if(s.type==='inbound-rtp'&&k==='audio'){ if(!best||(s.bytesReceived||0)>(best.bytesReceived||0)) best=s; } });
    out.growingTrackId = best ? (best.trackIdentifier||null) : null;
    out.inBytes = best ? (best.bytesReceived||0) : null;
    out.inLevel = best && best.audioLevel!=null ? +best.audioLevel.toFixed(3) : null;
    const el = document.getElementById('aRemote');
    const so = el ? el.srcObject : null;
    const bt = so && so.getAudioTracks ? so.getAudioTracks()[0] : null;
    out.boundTrack = bt ? {id: bt.id, muted: bt.muted, enabled: bt.enabled, readyState: bt.readyState} : null;
    out.el = el ? {paused: el.paused, muted: el.muted, volume: el.volume, currentTime: +el.currentTime.toFixed(2), readyState: el.readyState} : null;
    out.boundEqReceiver = !!(bt && rcvs.some(r=>r.track.id===bt.id));
    out.boundEqGrowing = !!(bt && out.growingTrackId && out.growingTrackId===bt.id);
  }catch(e){ out.err=String(e); }
  return out;
};
window.__energyOf = async function(which, ms){
  ms = ms || 3000;
  try{
    let stream = null;
    if (which === 'bound') {
      const el = document.getElementById('aRemote');
      stream = el ? el.srcObject : null;
    } else {
      const r = pc.getReceivers().find(r=>r.track && r.track.kind==='audio');
      stream = r ? new MediaStream([r.track]) : null;
    }
    if (!stream) return {err:'no-stream'};
    const tracks = stream.getAudioTracks();
    if (!tracks.length) return {err:'no-audio-track'};
    const AC = window.AudioContext || window.webkitAudioContext;
    const ctx = new AC();
    await ctx.resume();
    const src = ctx.createMediaStreamSource(stream);
    const an = ctx.createAnalyser(); an.fftSize = 2048;
    src.connect(an);
    const buf = new Float32Array(an.fftSize);
    let peak = 0, maxRms = 0, n = 0;
    const t0 = performance.now();
    while (performance.now() - t0 < ms) {
      an.getFloatTimeDomainData(buf);
      let sum = 0, pk = 0;
      for (let i=0;i<buf.length;i++){ const v=Math.abs(buf[i]); if(v>pk)pk=v; sum+=buf[i]*buf[i]; }
      const rms = Math.sqrt(sum/buf.length);
      if (pk>peak) peak=pk; if (rms>maxRms) maxRms=rms; n++;
      await new Promise(r=>setTimeout(r,100));
    }
    const ctxState = ctx.state;
    try{ src.disconnect(); }catch(e){}
    try{ await ctx.close(); }catch(e){}
    return {peak:+peak.toFixed(4), maxRms:+maxRms.toFixed(4), samples:n, ctxState:ctxState,
            trackId: tracks[0].id, trackMuted: tracks[0].muted, trackState: tracks[0].readyState};
  } catch(e){ return {err:String(e)}; }
};
'helpers-ready'`;

// ---- instrumen sisi TANGKAP (steer 2026-12-09 13:19) ----
// Kalau audioLevel inbound ≈ 0.00 padahal byte tumbuh, ujung jauh
// mengirim SILENCE ter-encode — tangkapannya yang mati, bukan
// putarnya. Tersangka spesifik: halaman PENERIMA (callee) sesudah
// menjawab offer restart — apakah track lokal/sender-nya tetap
// menangkap? Probe: state track sender + level keluar (media-
// source) + energi stream tangkapan lokal (analyser) + seri waktu
// level inbound (bukan snapshot tunggal — nada palsu berdenyut,
// snapshot bisa mendarat di fase diam).
const CAPTURE_HELPERS = `
window.__levelSeries = async function(ms){
  ms = ms || 6000;
  const lv = [], by = [];
  const t0 = performance.now();
  while (performance.now() - t0 < ms) {
    try {
      const rep = await pc.getStats();
      let best = null;
      rep.forEach(s=>{ const k=s.kind||s.mediaType; if(s.type==='inbound-rtp'&&k==='audio'){ if(!best||(s.bytesReceived||0)>(best.bytesReceived||0)) best=s; } });
      lv.push(best && best.audioLevel!=null ? +best.audioLevel.toFixed(3) : null);
      by.push(best ? (best.bytesReceived||0) : null);
    } catch(e) { lv.push(null); by.push(null); }
    await new Promise(r=>setTimeout(r,500));
  }
  const nums = lv.filter(v=>typeof v==='number');
  return { levels: lv, bytes: by,
           maxLevel: nums.length ? Math.max.apply(null, nums) : null,
           meanLevel: nums.length ? +(nums.reduce((a,b)=>a+b,0)/nums.length).toFixed(3) : null };
};
window.__senderInspect = async function(){
  const out = {};
  try {
    const snds = pc.getSenders().filter(s=>s.track && s.track.kind==='audio');
    out.senders = snds.map(s=>({ id: s.track.id, muted: s.track.muted, enabled: s.track.enabled, readyState: s.track.readyState }));
    out.localStream = (typeof localStream!=='undefined' && localStream)
      ? localStream.getAudioTracks().map(t=>({ id: t.id, muted: t.muted, enabled: t.enabled, readyState: t.readyState }))
      : null;
    const rep = await pc.getStats();
    let msLvl = null, outB = 0;
    rep.forEach(s=>{ const k=s.kind||s.mediaType; if(k!=='audio')return;
      if(s.type==='media-source' && typeof s.audioLevel==='number') msLvl = s.audioLevel;
      if(s.type==='outbound-rtp') outB += s.bytesSent||0; });
    out.outLevel = msLvl!=null ? +msLvl.toFixed(3) : null;
    out.outBytes = outB;
  } catch(e) { out.err = String(e); }
  return out;
};
window.__energyLocal = async function(ms){
  ms = ms || 3000;
  try {
    if (typeof localStream==='undefined' || !localStream) return {err:'no-localStream'};
    const AC = window.AudioContext || window.webkitAudioContext;
    const ctx = new AC();
    await ctx.resume();
    const src = ctx.createMediaStreamSource(localStream);
    const an = ctx.createAnalyser(); an.fftSize = 2048;
    src.connect(an);
    const buf = new Float32Array(an.fftSize);
    let peak = 0, maxRms = 0, n = 0;
    const t0 = performance.now();
    while (performance.now() - t0 < ms) {
      an.getFloatTimeDomainData(buf);
      let sum = 0, pk = 0;
      for (let i=0;i<buf.length;i++){ const v=Math.abs(buf[i]); if(v>pk)pk=v; sum+=buf[i]*buf[i]; }
      const rms = Math.sqrt(sum/buf.length);
      if (pk>peak) peak=pk; if (rms>maxRms) maxRms=rms; n++;
      await new Promise(r=>setTimeout(r,100));
    }
    try{ src.disconnect(); }catch(e){}
    try{ await ctx.close(); }catch(e){}
    return {peak:+peak.toFixed(4), maxRms:+maxRms.toFixed(4), samples:n};
  } catch(e) { return {err:String(e)}; }
};
'capture-helpers-ready'`;

async function probePage(browser, sid, label) {
  await evalJs(browser, sid, HELPERS);
  await evalJs(browser, sid, CAPTURE_HELPERS);
  const i1 = await evalJs(browser, sid, "window.__bindInspect()", true);
  const eBound = await evalJs(browser, sid, "window.__energyOf('bound', 3000)", true);
  let eRecv = null;
  if (i1 && !i1.boundEqGrowing) {
    eRecv = await evalJs(browser, sid, "window.__energyOf('receiver', 3000)", true);
  }
  const i2 = await evalJs(browser, sid, "window.__bindInspect()", true);
  const ctDelta = (i1 && i2 && i1.el && i2.el) ? +(i2.el.currentTime - i1.el.currentTime).toFixed(2) : null;
  // sisi tangkap halaman INI (yang didengar halaman LAWAN):
  const sInsp = await evalJs(browser, sid, "window.__senderInspect()", true);
  const eLocal = await evalJs(browser, sid, "window.__energyLocal(3000)", true);
  const series = await evalJs(browser, sid, "window.__levelSeries(6000)", true);
  console.log("  [" + label + "] inspect-1: " + JSON.stringify(i1));
  console.log("  [" + label + "] energi stream TERIKAT elemen: " + JSON.stringify(eBound));
  if (eRecv) console.log("  [" + label + "] energi stream RECEIVER (pembanding): " + JSON.stringify(eRecv));
  console.log("  [" + label + "] currentTime elemen maju: " + ctDelta + " dtk (selama jendela ukur)");
  console.log("  [" + label + "] SENDER lokal: " + JSON.stringify(sInsp));
  console.log("  [" + label + "] energi TANGKAPAN lokal (mic halaman ini): " + JSON.stringify(eLocal));
  console.log("  [" + label + "] seri level inbound (12x500ms): max=" + (series && series.maxLevel) + " mean=" + (series && series.meanLevel) + " levels=" + JSON.stringify(series && series.levels));
  return { i1, eBound, eRecv, ctDelta, sInsp, eLocal, series };
}

async function runCall(label, opt) {
  console.log("\n================ RUN " + label + " — relay=" + (opt.relay ? "ON" : "OFF") + " ================");
  const stamp = Date.now().toString(36) + Math.floor(Math.random() * 999);
  const nameA = "bndA" + stamp, nameB = "bndB" + stamp;
  const a = new MainClient(nameA), b = new MainClient(nameB);
  await a.connectRegister(); await b.connectRegister();
  console.log("akun: caller=@" + a.username + " callee=@" + b.username);

  a.send({ type: "call-start", to: b.username, mode: "voice" });
  const okMsg = await a.waitFor((m) => m.type === "call-ok" || m.type === "call-failed", 10000, "call-ok");
  console.log("call-start → " + okMsg.type + (okMsg.reason ? "/" + okMsg.reason : ""));
  if (okMsg.type !== "call-ok") throw new Error("call-start gagal");

  const portA = 9500 + Math.floor(Math.random() * 200);
  const br = await launchBrowser(portA, "/tmp/rtcbind-prof-" + stamp);
  try {
    const cfgA = { ws: WS_URL, token: a.token, me: a.username, peer: b.username, mode: "voice", role: "caller", relay: !!opt.relay };
    const pageA = await openCallPage(br, cfgA, "");
    let offerFrame;
    try {
      offerFrame = await b.waitFor((m) => m.type === "call-offer" && m.from === a.username, 45000, "offer sampai di B");
    } catch (e) {
      console.log("--- Log halaman A (offer tidak sampai) ---");
      for (const l of await readLogs(br, pageA.sid)) console.log("  " + l.slice(14));
      throw e;
    }
    const cfgB = { ws: WS_URL, token: b.token, me: b.username, peer: a.username, mode: "voice", role: "answerer", relay: !!opt.relay };
    const pageB = await openCallPage(br, cfgB, JSON.stringify(offerFrame.payload));

    const t0 = Date.now();
    let connAt = 0;
    while (Date.now() - t0 < 100000) {
      const sa = await evalJs(br, pageA.sid, STATS_EXPR, true);
      const sb = await evalJs(br, pageB.sid, STATS_EXPR, true);
      if (sa && sb && sa.cs === "connected" && sb.cs === "connected") { connAt = Date.now(); break; }
      const logsA = await readLogs(br, pageA.sid);
      if (logsA.some((l) => l.includes("PANGGILAN PUTUS"))) break;
      await sleep(1000);
    }
    console.log("connected dua sisi: " + (connAt ? ((connAt - t0) / 1000).toFixed(1) + " dtk" : "TIDAK"));
    if (!connAt) throw new Error("tidak connected");
    // biar byte inbound menumpuk dulu, lalu pastikan tumbuh
    await sleep(6000);
    const g1a = await evalJs(br, pageA.sid, STATS_EXPR, true);
    const g1b = await evalJs(br, pageB.sid, STATS_EXPR, true);
    await sleep(5000);
    const g2a = await evalJs(br, pageA.sid, STATS_EXPR, true);
    const g2b = await evalJs(br, pageB.sid, STATS_EXPR, true);
    console.log("pertumbuhan inbound 5 dtk: A " + (g1a && g1a.ai) + "→" + (g2a && g2a.ai) + " | B " + (g1b && g1b.ai) + "→" + (g2b && g2b.ai));

    console.log("--- PROBE IKATAN A (caller) ---");
    const pA = await probePage(br, pageA.sid, "A");
    console.log("--- PROBE IKATAN B (callee) ---");
    const pB = await probePage(br, pageB.sid, "B");

    const logsA = await readLogs(br, pageA.sid);
    const logsB = await readLogs(br, pageB.sid);
    const restarts = logsA.concat(logsB).filter((l) => l.includes("ICE RESTART #")).length;
    const ontracksA = logsA.filter((l) => l.includes("ontrack")).map((l) => l.slice(14));
    const ontracksB = logsB.filter((l) => l.includes("ontrack")).map((l) => l.slice(14));
    console.log("--- HASIL RUN " + label + " ---");
    console.log("restart total: " + restarts + " | ontrack A: " + JSON.stringify(ontracksA) + " | ontrack B: " + JSON.stringify(ontracksB));
    console.log("--- Log halaman A ---"); for (const l of logsA) console.log("  " + l.slice(14));
    console.log("--- Log halaman B ---"); for (const l of logsB) console.log("  " + l.slice(14));
    return { label, conn: true, restarts, pA, pB };
  } finally {
    try { br.proc.kill("SIGKILL"); } catch (e) {}
    a.close(); b.close();
  }
}

(async () => {
  await new Promise((r) => pageServer.listen(8899, "127.0.0.1", r));
  const which = (process.argv[2] || "all").toUpperCase();
  const runs = [];
  if (which === "ALL" || which === "CTRL") runs.push(["BIND-CTRL", { relay: false }]);
  if (which === "ALL" || which === "RELAY") runs.push(["BIND-RELAY", { relay: true }]);
  const results = [];
  for (const [label, opt] of runs) {
    try { results.push(await runCall(label, opt)); }
    catch (e) { console.log("RUN " + label + " GAGAL: " + (e && e.message)); results.push({ label, conn: false }); }
  }
  console.log("\n=== RINGKASAN IKATAN ===");
  for (const r of results) {
    const fmt = (p) => {
      if (!p || !p.i1) return "probe gagal";
      const i = p.i1;
      return "boundEqGrowing=" + i.boundEqGrowing + " boundMuted=" + (i.boundTrack && i.boundTrack.muted) +
        " energiTerikat(peak)=" + (p.eBound && p.eBound.peak) +
        (p.eRecv ? " energiReceiver(peak)=" + p.eRecv.peak : "") +
        " ctMaju=" + p.ctDelta + " elPaused=" + (i.el && i.el.paused) +
        " levelIn(max/mean)=" + (p.series && p.series.maxLevel) + "/" + (p.series && p.series.meanLevel) +
        " senderTrack=" + (p.sInsp && p.sInsp.senders && p.sInsp.senders[0] ? (p.sInsp.senders[0].readyState + "/muted=" + p.sInsp.senders[0].muted + "/enabled=" + p.sInsp.senders[0].enabled) : "?") +
        " outLevel=" + (p.sInsp && p.sInsp.outLevel) +
        " energiMicLokal(peak)=" + (p.eLocal && p.eLocal.peak);
    };
    console.log(r.label + ": connected=" + (r.conn ? "ya" : "TIDAK") + " restart=" + (r.restarts != null ? r.restarts : "?"));
    if (r.pA) console.log("  A: " + fmt(r.pA));
    if (r.pB) console.log("  B: " + fmt(r.pB));
  }
  pageServer.close();
  process.exit(0);
})();
