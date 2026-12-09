// Repro 1: node<->node, live server, mirror of user's pattern.
// Web role = mixed-case name (like "Ddfathu"), APK role = lowercase (like "ddfathu2").
// W -> P chat; P captures the EXACT `from` string; P replies with to = that string
// (that's exactly what the APK does: conversation key = incoming `from`).
// Also P -> W using the users-list spelling of W's name.
const WebSocket = require("/home/hatch/workspace/cfwv2ray-fix/test-blank/node_modules/ws");
const URL = "wss://d2cat.pages.dev/ws";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

class Client {
  constructor(name) {
    this.name = name; this.inbox = []; this.waiters = [];
    this.ws = new WebSocket(URL);
    this.ws.on("message", (d) => {
      let m; try { m = JSON.parse(d.toString()); } catch (e) { return; }
      this.inbox.push(m);
      this.waiters = this.waiters.filter((w) => !w(m));
    });
    this.opened = new Promise((res, rej) => { this.ws.on("open", res); this.ws.on("error", rej); });
  }
  sendRaw(s) { this.ws.send(s); }
  send(o) { this.ws.send(JSON.stringify(o)); }
  waitFor(pred, timeout = 8000, desc = "") {
    const found = this.inbox.find(pred);
    if (found) return Promise.resolve(found);
    return new Promise((res, rej) => {
      const w = (m) => { if (pred(m)) { clearTimeout(t); res(m); return true; } return false; };
      const t = setTimeout(() => rej(new Error(this.name + " timeout: " + desc)), timeout);
      this.waiters.push(w);
    });
  }
  close() { try { this.ws.close(); } catch (e) {} }
}

(async () => {
  const stamp = Date.now().toString(36);
  const W = "DdfathuW" + stamp;       // web role, capital D (mirror "Ddfathu")
  const P = "ddfathu2" + stamp;       // apk role, lowercase (mirror "ddfathu2")
  let fail = 0;
  const ok = (c, l, x) => { console.log((c ? "PASS " : "FAIL ") + l + (x ? " | " + x : "")); if (!c) fail++; };

  const w = new Client("W"); await w.opened;
  w.send({ type: "register", username: W, email: W + "@test.local", password: "rahasia1" });
  const wAuth = await w.waitFor((m) => m.type === "auth-ok", 8000, "W auth");
  ok(wAuth.username === W, "W registered, canonical username", wAuth.username);

  const p = new Client("P"); await p.opened;
  p.send({ type: "register", username: P, email: P + "@test.local", password: "rahasia2" });
  const pAuth = await p.waitFor((m) => m.type === "auth-ok", 8000, "P auth");
  ok(pAuth.username === P, "P registered, canonical username", pAuth.username);

  // W -> P (the direction that WORKS for the user)
  w.send({ type: "chat", to: P, body: "halo dari web" });
  const gotByP = await p.waitFor((m) => m.type === "chat" && m.body === "halo dari web", 8000, "P recv W chat").catch((e) => null);
  ok(!!gotByP, "W->P chat delivered");
  const fromSeenByP = gotByP && gotByP.from;
  console.log("     P saw from = " + JSON.stringify(fromSeenByP));

  // P -> W, APK's EXACT frame: org.json order type,to,body; to = conversation key = `from` string.
  const apkFrame = '{"type":"chat","to":' + JSON.stringify(fromSeenByP) + ',"body":"balasan dari apk"}';
  console.log("     APK exact frame: " + apkFrame);
  p.sendRaw(apkFrame);
  const gotByW = await w.waitFor((m) => m.type === "chat" && m.body === "balasan dari apk", 8000, "W recv P reply").catch((e) => null);
  ok(!!gotByW, "P->W chat (to = exact `from` string) delivered", gotByW ? "from=" + gotByW.from : "TIMEOUT");

  // P -> W, to = users-list spelling as P sees it
  const usersMsg = await p.waitFor((m) => m.type === "users" && m.list.includes(W), 8000, "P users list").catch(() => null);
  const listSpelling = usersMsg && usersMsg.list.find((u) => u.toLowerCase() === W.toLowerCase());
  console.log("     users-list spelling of W = " + JSON.stringify(listSpelling));
  p.send({ type: "chat", to: listSpelling, body: "balasan kedua" });
  const gotByW2 = await w.waitFor((m) => m.type === "chat" && m.body === "balasan kedua", 8000, "W recv P reply2").catch((e) => null);
  ok(!!gotByW2, "P->W chat (to = users-list spelling) delivered");

  // P -> W, to = all-lowercase typed spelling
  p.send({ type: "chat", to: W.toLowerCase(), body: "balasan ketiga" });
  const gotByW3 = await w.waitFor((m) => m.type === "chat" && m.body === "balasan ketiga", 8000, "W recv P reply3").catch((e) => null);
  ok(!!gotByW3, "P->W chat (to = lowercase) delivered");

  // --- v0.3.6: media + caption, frame mentah PERSIS org.json APK ---
  // dispatchChat APK menyusun: type,to,body,id lalu media{id,kind,
  // mime,size,name}. Caption = body. Replay string mentahnya ke W.
  const pngB = Buffer.concat([Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]), Buffer.from("apk-shape-" + stamp)]);
  const upRes = await fetch("https://d2cat.pages.dev/api/upload", {
    method: "POST",
    headers: { Authorization: "Bearer " + pAuth.token, "Content-Type": "image/png", "X-Media-Kind": "image", "X-File-Name": encodeURIComponent("IMG_shape.png") },
    body: pngB,
  });
  const upJ = await upRes.json().catch(() => null);
  ok(!!upJ && upJ.ok && /^[a-f0-9]{32}$/.test(upJ.id || ""), "APK-SHAPE media: upload dari peran APK -> id", upJ && upJ.id);
  const capBody = "caption dari apk " + stamp;
  const rawFrame = '{"type":"chat","to":' + JSON.stringify(W) + ',"body":' + JSON.stringify(capBody) +
    ',"id":"m' + stamp + '-7","media":{"id":"' + (upJ && upJ.id) + '","kind":"image","mime":"image/png","size":' +
    pngB.length + ',"name":"IMG_shape.png"}}';
  console.log("     APK exact media frame: " + rawFrame);
  p.sendRaw(rawFrame);
  const gotMedia = await w.waitFor(
    (m) => m.type === "chat" && m.body === capBody && m.media && m.media.id === (upJ && upJ.id) && typeof m.media.url === "string",
    8000, "W recv APK media+caption"
  ).catch(() => null);
  ok(!!gotMedia, "APK-SHAPE media: W menerima media + caption UTUH dari frame mentah APK",
    gotMedia ? "media.url=" + String(gotMedia.media.url).slice(0, 40) + "…" : "TIMEOUT");
  const ackM = await p.waitFor(
    (m) => m.type === "chat-ack" && m.id === "m" + stamp + "-7" && m.status === "delivered",
    8000, "P ack media"
  ).catch(() => null);
  ok(!!ackM, "APK-SHAPE media: ack delivered kembali ke peran APK (id cocok)");

  // --- v0.3.7: aksi pesan, frame mentah PERSIS org.json APK ---
  // deleteMsg APK: JSONObject type,to,id. editMsg APK: type,to,id,
  // body. Replay string mentahnya; W harus menerima relay-nya.
  const actId = "m" + stamp + "-9";
  const rawChat = '{"type":"chat","to":' + JSON.stringify(W) + ',"body":"pesan aksi apk","id":"' + actId + '"}';
  p.sendRaw(rawChat);
  const gotAct = await w.waitFor(
    (m) => m.type === "chat" && m.id === actId && m.from === P,
    8000, "W recv APK chat ber-id"
  ).catch(() => null);
  ok(!!gotAct, "APK-SHAPE aksi: W menerima chat APK lengkap dengan id-nya");
  const rawEdit = '{"type":"chat-edit","to":' + JSON.stringify(W) + ',"id":"' + actId + '","body":"hasil edit dari apk"}';
  console.log("     APK exact edit frame: " + rawEdit);
  p.sendRaw(rawEdit);
  const gotEdit = await w.waitFor(
    (m) => m.type === "chat-edit" && m.from === P && m.id === actId && m.body === "hasil edit dari apk",
    8000, "W recv APK chat-edit relay"
  ).catch(() => null);
  ok(!!gotEdit, "APK-SHAPE aksi: frame chat-edit mentah APK ter-relay utuh (from/id/body)");
  const rawDel = '{"type":"chat-delete","to":' + JSON.stringify(W) + ',"id":"' + actId + '"}';
  console.log("     APK exact delete frame: " + rawDel);
  p.sendRaw(rawDel);
  const gotDel = await w.waitFor(
    (m) => m.type === "chat-delete" && m.from === P && m.id === actId,
    8000, "W recv APK chat-delete relay"
  ).catch(() => null);
  ok(!!gotDel, "APK-SHAPE aksi: frame chat-delete mentah APK ter-relay utuh (from/id)");

  w.close(); p.close();
  await sleep(300);
  console.log(fail === 0 ? "REPRO1: ALL PASS" : "REPRO1: " + fail + " FAILURES");
  process.exit(fail ? 1 : 0);
})().catch((e) => { console.error("FATAL", e); process.exit(2); });
