package harness

import org.json.JSONObject
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread
import kotlin.system.exitProcess

// WriterMain — bukti vonis v0.3.10: TULISAN SOCKET TIDAK BOLEH
// dieksekusi thread pemanggil send(). Log HP user 2026-12-09
// 11:19 memvonis versi lama: frame chat-read/call-start/users
// gagal dengan NetworkOnMainThreadException karena send() menulis
// langsung di main thread → klien salah vonis "socket mati" →
// reconnect paksa berantai tiap aksi UI.
//
// Di sini SvcCore (cermin ChatService v0.3.10) dipanggil dari
// BANYAK thread — termasuk thread JVM bernama "main" (peran
// main thread Android) dan thread-thread bernama ala UI/binder —
// dan WsClient mencatat nama thread pengeksekusi SETIAP tulisan
// frame. Aseri: semua tulisan terjadi di "d2cat-writer", semua
// chat sampai tepat sekali, nol reconnect paksa, satu socket.
// Loop ping service (25 dtk) ikut berjalan ±65 dtk supaya tulisan
// ping + auth + balasan Pong juga masuk catatan yang diasersi.

private var failures = 0
private fun ok(cond: Boolean, label: String, extra: String = "") {
    println((if (cond) "PASS  " else "FAIL  ") + label + if (extra.isNotEmpty()) "  | $extra" else "")
    if (!cond) failures++
}
private fun sleep(ms: Long) { try { Thread.sleep(ms) } catch (e: InterruptedException) { } }

fun main() {
    val url = "wss://d2cat.pages.dev/ws"
    val stamp = System.currentTimeMillis().toString(36)
    val nameA = "wrA" + stamp
    val nameB = "wrB" + stamp
    println("WriterMain — A=@$nameA B=@$nameB server=$url")
    println("thread pemanggil main() bernama: " + Thread.currentThread().name)

    // ---------- B: penerima mentah ----------
    val bBodies = mutableListOf<String>()
    val bAuthed = AtomicBoolean(false)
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
                "auth-ok" -> bAuthed.set(true)
                "chat" -> synchronized(bBodies) { bBodies.add(m.optString("body")) }
            }
        }
        override fun onClosed(reason: String) { println("B socket TUTUP: $reason") }
    })
    bClient.connect()
    val bPing = thread {
        while (!Thread.currentThread().isInterrupted) {
            sleep(20000)
            if (bAuthed.get()) { try { bClient.send(JSONObject().put("type", "ping").toString()) } catch (e: Exception) { } }
        }
    }
    var waited = 0
    while (!bAuthed.get() && waited < 15000) { sleep(250); waited += 250 }
    ok(bAuthed.get(), "B register + auth-ok")

    // ---------- A: SvcCore ----------
    val aToken = AtomicReference<String?>(null)
    val core = SvcCore(url) { aToken.get() }
    val aAuthed = AtomicBoolean(false)
    core.onAuthOk = {
        val t = core.lastToken
        if (!t.isNullOrEmpty()) aToken.set(t)
        aAuthed.set(true)
    }
    core.connect(JSONObject().put("type", "register")
        .put("username", nameA).put("email", nameA + "@test.local")
        .put("password", "rahasia1"))
    waited = 0
    while (!aAuthed.get() && waited < 15000) { sleep(250); waited += 250 }
    ok(aAuthed.get(), "A register + auth-ok lewat SvcCore")
    ok(core.openCount == 1, "A openSocket tepat 1x", "openCount=" + core.openCount)

    // ---------- beban: send() dari banyak thread ----------
    val perThread = 8
    val senderNames = listOf("main", "ui-thread-sim", "binder-1-sim", "latar-sim")
    val sentCount = AtomicInteger(0)
    val senders = senderNames.map { tname ->
        thread(name = tname) {
            for (i in 1..perThread) {
                val id = "wr-$stamp-$tname-$i"
                core.send(JSONObject().put("type", "chat").put("to", nameB)
                    .put("body", "writer-$tname-$i").put("id", id).toString())
                sentCount.incrementAndGet()
                // frame non-chat ala aksi UI (users/chat-read/call-start
                // adalah frame yang kena NetworkOnMainThreadException
                // di HP) — ikut dikirim dari thread yang sama.
                core.send(JSONObject().put("type", "users").toString())
                core.send(JSONObject().put("type", "chat-read").put("to", nameB).toString())
                sleep(300)
            }
        }
    }
    // thread "main" di atas adalah thread buatan bernama main;
    // main() sendiri (thread JVM "main" asli) juga ikut mengirim:
    for (i in 1..perThread) {
        val id = "wr-$stamp-realmain-$i"
        core.send(JSONObject().put("type", "chat").put("to", nameB)
            .put("body", "writer-realmain-$i").put("id", id).toString())
        sentCount.incrementAndGet()
        sleep(200)
    }
    senders.forEach { it.join(15000) }
    val totalChats = perThread * (senderNames.size + 1)

    // tunggu semua chat sampai di B
    var w = 0
    while (w < 20000) {
        val n = synchronized(bBodies) { bBodies.size }
        if (n >= totalChats) break
        sleep(250); w += 250
    }
    val recvCount = synchronized(bBodies) { bBodies.size }
    ok(recvCount == totalChats, "semua chat sampai di B tepat sekali", "recv=$recvCount kirim=$totalChats")
    val dupes = synchronized(bBodies) { bBodies.groupBy { it }.filter { it.value.size > 1 } }
    ok(dupes.isEmpty(), "tidak ada chat ganda di B", dupes.keys.joinToString(","))

    // biar loop ping service (25 dtk) menembak minimal 2x — tulisan
    // ping + auth + pong juga harus tercatat dari thread penulis.
    println("menunggu ±65 dtk supaya loop ping ikut tercatat…")
    sleep(65000)

    val threads = core.writeThreadsSnapshot()
    ok(threads.isNotEmpty(), "ada catatan tulisan frame di WsClient A", "entri=" + threads.size)
    val distinct = threads.toSet()
    ok(distinct == setOf("d2cat-writer"), "SEMUA tulisan frame dieksekusi thread d2cat-writer",
        "thread terlihat=" + distinct.joinToString(",") + " total=" + threads.size)
    ok(core.forceReconnectCount == 0, "reconnect paksa 0x selama beban multi-thread", "count=" + core.forceReconnectCount)
    ok(core.openCount == 1, "tetap SATU socket dari awal sampai akhir", "openCount=" + core.openCount)

    core.stop()
    bPing.interrupt()
    try { bClient.close() } catch (e: Exception) { }
    println(if (failures == 0) "WRITER-HARNESS: ALL PASS" else "WRITER-HARNESS: " + failures + " FAILURES")
    exitProcess(if (failures == 0) 0 else 1)
}
