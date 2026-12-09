package harness

import org.json.JSONObject
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread
import kotlin.system.exitProcess

// Harness JVM v0.3.3 — WsClient VERBATIM + port inti ChatService,
// melawan server LIVE (wss://d2cat.pages.dev/ws), dijalankan di VPS.
//
// Fase 1 (~90 dtk, SATU koneksi): register A lewat SvcCore, lalu
// 5 chat pada ~2/22/42/62/82 dtk. Yang dibuktikan:
//   - openSocket cuma 1x, reconnect paksa 0x (koneksi tidak pernah
//     kelaparan pong seperti log HP 2026-12-09)
//   - gap pong tidak pernah >40 dtk (loop ping thread-sendiri jalan)
//   - tiap chat TERTULIS <2 dtk sesudah send() (tanpa antrean di
//     socket yang sudah auth), di-ack "delivered" <5 dtk, dan
//     diterima B TEPAT SEKALI
//   - chat #3 dikirim dua kali berturut-turut (dedupe tertulis-
//     belum-diack): tetap 1x tulis di kawat, 1x diterima B
// Fase 2 (kill-and-revive): socket A dibunuh dari luar; chat yang
// dikirim pas mati harus MENGANTRE (tidak tertulis), enqueue ulang
// id yang sama tetap 1 entri; sesudah reconnect otomatis + auth,
// flush menulisnya TEPAT SEKALI dan B menerimanya sekali.

private var failures = 0
private fun ok(cond: Boolean, label: String, extra: String = "") {
    println((if (cond) "PASS  " else "FAIL  ") + label + if (extra.isNotEmpty()) "  | $extra" else "")
    if (!cond) failures++
}
private fun sleep(ms: Long) { try { Thread.sleep(ms) } catch (e: InterruptedException) { } }
private fun now() = System.currentTimeMillis()

fun main() {
    val url = "wss://d2cat.pages.dev/ws"
    val stamp = now().toString(36)
    val nameA = "hkA" + stamp
    val nameB = "hkB" + stamp
    println("harness v0.3.3 — A=@" + nameA + " B=@" + nameB + " server=" + url)

    // ---------- B: penerima, WsClient mentah + ping berkala ----------
    val bChats = mutableListOf<JSONObject>()
    val bAuthedFlag = java.util.concurrent.atomic.AtomicBoolean(false)
    lateinit var bClient: WsClient
    bClient = WsClient(url, object : WsClient.Listener {
        override fun onOpen() {
            bClient.send(JSONObject().put("type", "register")
                .put("username", nameB).put("email", nameB + "@test.local")
                .put("password", "rahasia2").toString())
        }
        override fun onMessage(text: String) {
            val m = try { JSONObject(text) } catch (e: Exception) { return }
            when (m.optString("type")) {
                "auth-ok" -> { bAuthedFlag.set(true); println("B auth-ok sebagai @" + m.optString("username")) }
                "chat" -> synchronized(bChats) { bChats.add(m) }
            }
        }
        override fun onClosed(reason: String) { println("B socket TUTUP: " + reason) }
    })
    bClient.connect()
    // B harus rajin ping juga — server memangkas socket utama yang
    // diam >60 dtk (itu perilaku server yang BENAR).
    val bPing = thread {
        while (!Thread.currentThread().isInterrupted) {
            sleep(20000)
            if (bAuthedFlag.get()) { try { bClient.send(JSONObject().put("type", "ping").toString()) } catch (e: Exception) { } }
        }
    }
    var waited = 0
    while (!bAuthedFlag.get() && waited < 15000) { sleep(250); waited += 250 }
    ok(bAuthedFlag.get(), "B register + auth-ok")

    // ---------- A: lewat SvcCore (port ChatService v0.3.3) ----------
    val aToken = java.util.concurrent.atomic.AtomicReference<String?>(null)
    val core = SvcCore(url) { aToken.get() }
    val authLatch = CountDownLatch(1)
    core.onAuthOk = {
        val t = core.lastToken
        if (!t.isNullOrEmpty()) aToken.set(t)
        authLatch.countDown()
    }
    core.connect(JSONObject().put("type", "register")
        .put("username", nameA).put("email", nameA + "@test.local")
        .put("password", "rahasia1"))
    val gotAuth = authLatch.await(15, TimeUnit.SECONDS)
    ok(gotAuth && core.isAuthed, "A register + auth-ok lewat SvcCore")
    ok(core.openCount == 1, "A openSocket tepat 1x sesudah connect", "openCount=" + core.openCount)
    val t0 = now()

    // ---------- Fase 1: 5 chat selama ~90 dtk, satu koneksi ----------
    val sendTimes = mutableMapOf<String, Long>()
    val ids = (1..5).map { "h" + stamp + "-" + it }
    val offsets = longArrayOf(2000, 22000, 42000, 62000, 82000)
    var maxPongGapSeen = 0L
    for (i in 0 until 5) {
        val target = t0 + offsets[i]
        // sambil menunggu slot kirim berikutnya, awasi kesegaran pong
        while (now() < target) {
            sleep(1000)
            if (core.lastPongAt > 0) {
                val g = now() - core.lastPongAt
                if (g > maxPongGapSeen) maxPongGapSeen = g
            }
        }
        val id = ids[i]
        val frame = JSONObject().put("type", "chat").put("to", nameB)
            .put("body", "harness-" + stamp + "-" + (i + 1)).put("id", id).toString()
        sendTimes[id] = now()
        val handed = core.send(frame)
        if (i == 2) {
            // probe dedupe: kirim frame yang sama PERSIS sekali lagi
            // selagi tertulis-belum-diack → tidak boleh ada tulis kedua.
            val handed2 = core.send(frame)
            ok(handed && handed2, "chat #3 + kirim-ganda dedupe diterima service (handed)")
        }
    }
    // beri waktu ack terakhir mendarat
    sleep(6000)

    for (i in 0 until 5) {
        val id = ids[i]
        val body = "harness-" + stamp + "-" + (i + 1)
        val writes = synchronized(core.writeEvents) { core.writeEvents.filter { it.first == id } }
        val sentAt = sendTimes[id] ?: 0L
        ok(writes.size == 1, "chat " + (i + 1) + " tertulis TEPAT 1x di kawat", "writes=" + writes.size)
        if (writes.size == 1) {
            val dt = writes[0].second - sentAt
            ok(dt < 2000, "chat " + (i + 1) + " tertulis SEGERA (<2 dtk, tanpa antrean)", "dt=" + dt + "ms")
        }
        val ack = synchronized(core.acks) { core.acks.firstOrNull { it.optString("id") == id } }
        ok(ack != null && ack.optString("status") == "delivered",
            "chat " + (i + 1) + " di-ack delivered", ack?.optString("status") ?: "TIDAK ADA ACK")
        val recv = synchronized(bChats) { bChats.count { it.optString("body") == body } }
        ok(recv == 1, "chat " + (i + 1) + " diterima B TEPAT 1x", "recv=" + recv)
    }
    ok(core.openCount == 1, "fase 1: tetap SATU socket (tanpa reconnect)", "openCount=" + core.openCount)
    ok(core.forceReconnectCount == 0, "fase 1: reconnect paksa 0x", "count=" + core.forceReconnectCount)
    ok(maxPongGapSeen < 40000, "fase 1: gap pong maks <40 dtk (loop ping sehat)", "maxGap=" + (maxPongGapSeen / 1000) + "s")
    ok(core.isAuthed, "fase 1: A masih authed di akhir")

    // ---------- Fase 2: bunuh socket, antre, revive, flush sekali ----------
    val killId = "h" + stamp + "-kill"
    val killBody = "harness-" + stamp + "-kill"
    val killFrame = JSONObject().put("type", "chat").put("to", nameB)
        .put("body", killBody).put("id", killId).toString()
    core.killSocketForTest()
    var w2 = 0
    while (core.isAuthed && w2 < 6000) { sleep(100); w2 += 100 }
    ok(!core.isAuthed, "fase 2: kematian socket terdeteksi (isAuthed=false)")
    // Jendela deterministik: onClosed menjadwalkan reconnect di
    // +3000ms. Semua asersi antrean HARUS selesai di dalam jendela
    // itu (sebelum revive) — kalau tidak, frame-nya keburu ter-flush
    // dan asersi "masih mengantre" jadi balapan dengan jam, bukan
    // menguji logika. (Kegagalan lari pertama fase 2 persis di sini.)
    val flipAt = now()
    val handedKill = core.send(killFrame)
    ok(handedKill, "fase 2: send pas socket mati diterima (mengantre)")
    val writesWhileDead = synchronized(core.writeEvents) { core.writeEvents.count { it.first == killId } }
    ok(writesWhileDead == 0, "fase 2: frame mati TIDAK tertulis selagi socket mati", "writes=" + writesWhileDead)
    core.send(killFrame) // enqueue ulang id yang sama — harus tetap 1 entri
    ok(core.outboxCountFor(killId) == 1, "fase 2: enqueue ulang id sama → tetap 1 entri antrean",
        "entries=" + core.outboxCountFor(killId))
    ok(now() - flipAt < 2500, "fase 2: asersi antrean selesai di dalam jendela pra-revive",
        "elapsed=" + (now() - flipAt) + "ms")
    // tunggu revive otomatis (jadwal reconnect 3 dtk) + flush
    var w3 = 0
    var flushed = false
    while (w3 < 25000) {
        sleep(500); w3 += 500
        val wr = synchronized(core.writeEvents) { core.writeEvents.count { it.first == killId } }
        if (wr >= 1) { flushed = true; break }
    }
    ok(flushed, "fase 2: frame antrean ter-flush sesudah revive")
    sleep(3000)
    val killWrites = synchronized(core.writeEvents) { core.writeEvents.count { it.first == killId } }
    ok(killWrites == 1, "fase 2: flush menulis TEPAT 1x", "writes=" + killWrites)
    val killAck = synchronized(core.acks) { core.acks.firstOrNull { it.optString("id") == killId } }
    ok(killAck != null && killAck.optString("status") == "delivered",
        "fase 2: frame revive di-ack delivered", killAck?.optString("status") ?: "TIDAK ADA ACK")
    val killRecv = synchronized(bChats) { bChats.count { it.optString("body") == killBody } }
    ok(killRecv == 1, "fase 2: B menerima pesan revive TEPAT 1x", "recv=" + killRecv)
    ok(core.openCount == 2, "fase 2: tepat SATU socket revive (open total 2x)", "openCount=" + core.openCount)

    core.stop()
    bPing.interrupt()
    try { bClient.close() } catch (e: Exception) { }
    println(if (failures == 0) "HARNESS: ALL PASS" else "HARNESS: " + failures + " FAILURES")
    exitProcess(if (failures == 0) 0 else 1)
}
