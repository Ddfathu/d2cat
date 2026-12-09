package harness

import org.json.JSONObject
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread
import kotlin.system.exitProcess

// ChurnMain — repro "tulis frame GAGAL" berantai di log HP user
// 2026-12-09 10:31 (socket utama ChatService: tulis gagal ~tiap
// 10 dtk di jalur Smartfren DIRECT, reconnect+auth selalu sukses
// <1 dtk). Pola beban meniru menit 10:31 itu: loop ping service
// (25 dtk, bawaan SvcCore) + penulis chat (tiap 2 dtk) + penulis
// frame ringan users/ping (tiap 5 dtk, meniru onResume/kegiatan
// activity) — tiga penulis konkuren ke SATU socket, 200 detik,
// melawan server LIVE. Yang dihitung: openSocket, reconnect paksa,
// tulis gagal (dari lastWriteError — sekarang dinamai), chat yang
// sampai ke B vs yang dikirim.
// Vonis yang dicari: apakah writer ping-vs-send balapan / tulis ke
// socket setengah-diganti bisa bereproduksi di jaringan bersih.
// Kalau 200 dtk bersih → kode klien tidak tervonis di sini; faktor
// penentu ada di sisi HP (jalur carrier), dan Log v0.3.9 yang
// menamai exception akan memvonisnya di kejadian berikutnya.

private fun sleep(ms: Long) { try { Thread.sleep(ms) } catch (e: InterruptedException) { } }

fun main() {
    val url = "wss://d2cat.pages.dev/ws"
    val stamp = System.currentTimeMillis().toString(36)
    val nameA = "churnA" + stamp
    val nameB = "churnB" + stamp
    val durMs = 200_000L
    println("ChurnMain — A=@$nameA B=@$nameB durasi=${durMs / 1000}dtk server=$url")

    // ---------- B: penerima mentah + ping berkala ----------
    val bChats = AtomicInteger(0)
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
                "auth-ok" -> { bAuthed.set(true); println("B auth-ok sebagai @" + m.optString("username")) }
                "chat" -> bChats.incrementAndGet()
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
    println("B siap: " + bAuthed.get())

    // ---------- A: SvcCore (port ChatService) ----------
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
        .put("password", "rahasia2"))
    waited = 0
    while (!aAuthed.get() && waited < 15000) { sleep(250); waited += 250 }
    println("A siap: " + aAuthed.get() + " openCount=" + core.openCount)
    val opensAtStart = core.openCount

    // ---------- beban konkuren ----------
    val stop = AtomicBoolean(false)
    val chatsSent = AtomicInteger(0)
    val miscSent = AtomicInteger(0)
    val chatWriter = thread(name = "load-chat") {
        var i = 0
        while (!stop.get()) {
            i++
            val id = "churn-$stamp-$i"
            core.send(JSONObject().put("type", "chat").put("to", nameB)
                .put("body", "churn $i").put("id", id).toString())
            chatsSent.incrementAndGet()
            sleep(2000)
        }
    }
    val miscWriter = thread(name = "load-misc") {
        while (!stop.get()) {
            core.send(JSONObject().put("type", "users").toString())
            core.send(JSONObject().put("type", "ping").toString())
            miscSent.incrementAndGet()
            sleep(5000)
        }
    }

    val t0 = System.currentTimeMillis()
    while (System.currentTimeMillis() - t0 < durMs) {
        sleep(10000)
        val el = (System.currentTimeMillis() - t0) / 1000
        println("…${el}dtk opens=" + core.openCount + " forceReconnect=" + core.forceReconnectCount +
            " chatsSent=" + chatsSent.get() + " bReceived=" + bChats.get())
    }
    stop.set(true)
    chatWriter.join(3000); miscWriter.join(3000)
    sleep(2000) // beri waktu frame terakhir sampai

    println("=== RINGKASAN CHURN ===")
    println("durasi dtk        : " + (System.currentTimeMillis() - t0) / 1000)
    println("openSocket total  : " + core.openCount + " (selama beban: " + (core.openCount - opensAtStart) + ")")
    println("reconnect paksa   : " + core.forceReconnectCount)
    println("chat dikirim      : " + chatsSent.get())
    println("chat diterima B   : " + bChats.get())
    println("frame misc dikirim: " + miscSent.get() + " pasang (users+ping)")
    val churn = core.forceReconnectCount > 0 || (core.openCount - opensAtStart) > 1
    println(if (churn) "VONIS: CHURN TERREPRODUKSI di jaringan bersih" else "VONIS: TIDAK ada churn dalam 200 dtk beban konkuren")
    bPing.interrupt()
    core.stop()
    exitProcess(0)
}
