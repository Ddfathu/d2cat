package harness

import org.json.JSONObject
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import kotlin.concurrent.thread

// Log sederhana pengganti D2Log (Android) buat harness JVM.
object HLog {
    private val fmt = SimpleDateFormat("HH:mm:ss.SSS", Locale.getDefault())
    @Synchronized fun add(tag: String, msg: String) {
        println(fmt.format(Date()) + " [" + tag + "] " + msg)
    }
}

// Port JVM dari inti manajemen koneksi ChatService (app/src/
// MainActivity.kt; terakhir diselaraskan v0.3.10 — thread penulis
// tunggal "d2cat-writer": send() cuma mengantre, drainOutbox/auth/
// ping/balasan Pong semua dieksekusi thread penulis). Logika
// koneksinya disalin setia:
// SATU pemilik socket + flag `connecting`, listener berjaga
// identitas (client !== c → abaikan), auth dikirim lewat instans
// sendiri, outbox dedupe per-id (LinkedHashMap), unackedIds,
// flush tepat-sekali (cabut-sebelum-tulis), loop ping di thread
// sendiri (25 dtk; gap>40 dicatat; pong mati >70 dtk / tulis ping
// gagal → reconnect paksa; exception dicatat & loop LANJUT),
// onWriteError → reconnect paksa.
// Perbedaan platform saja: Handler→thread tidur (scheduleReconnect),
// SharedPreferences→tokenProvider, Notification/startFg dibuang
// (bukan logika koneksi), D2Log→HLog.
class SvcCore(private val wsUrl: String, private val tokenProvider: () -> String?) {

    @Volatile private var client: WsClient? = null
    @Volatile private var connecting = false
    @Volatile private var pendingAuth: JSONObject? = null
    @Volatile private var stopped = true
    private var reconnectDelay = 3000L
    @Volatile var isAuthed: Boolean = false
        private set
    @Volatile var authedUser: String? = null
        private set
    @Volatile var lastToken: String? = null
        private set
    @Volatile var lastPongAt: Long = 0L
        private set
    @Volatile private var pingThread: Thread? = null

    // v0.3.10 (cermin app): nilai outbox = OutFrame (teks + flag
    // queued) dan SEMUA tulisan socket pindah ke thread penulis.
    private class OutFrame(val text: String, var queued: Boolean)
    private val outbox = LinkedHashMap<String, OutFrame>()
    private val unackedIds = mutableSetOf<String>()

    // ===== v0.3.10 (cermin app): thread penulis "d2cat-writer" =====
    private val writeQueue = java.util.concurrent.LinkedBlockingQueue<() -> Unit>()
    @Volatile private var writerThread: Thread? = null
    @Volatile private var writerRun = false
    private fun startWriter() {
        val t = writerThread
        if (t != null && t.isAlive) return
        writerRun = true
        writerThread = thread(name = "d2cat-writer") {
            while (writerRun) {
                val task = try { writeQueue.poll(500, java.util.concurrent.TimeUnit.MILLISECONDS) }
                    catch (e: InterruptedException) { break }
                if (task == null) continue
                try { task() } catch (e: Exception) {
                    HLog.add("NET", "thread penulis kena exception: " + (e.message ?: e.javaClass.simpleName) + " — penulis LANJUT")
                }
            }
            HLog.add("NET", "thread penulis selesai")
        }
    }
    private fun postWrite(task: () -> Unit) { startWriter(); writeQueue.offer(task) }
    private fun kickDrain() { postWrite { drainOutbox() } }
    private fun stopWriter() {
        writerRun = false
        writerThread?.interrupt()
        writerThread = null
    }
    // Hook tes: instans WsClient terakhir + snapshot nama thread
    // pengeksekusi tulisan frame-nya (WriterMain menegaskan semua
    // entri == "d2cat-writer").
    @Volatile var lastClientRef: WsClient? = null
        private set
    fun writeThreadsSnapshot(): List<String> {
        val c = lastClientRef ?: return emptyList()
        return synchronized(c.writeThreadNames) { c.writeThreadNames.toList() }
    }

    // Observasi buat tes
    @Volatile var openCount = 0
        private set
    @Volatile var forceReconnectCount = 0
        private set
    val writeEvents = mutableListOf<Pair<String, Long>>() // (chatId, ts) — tulis BENAR-BENAR ke kawat
    val rearmEvents = mutableListOf<Pair<String, Long>>() // sinyal pasang-ulang timer ack (dedupe state 2)
    val acks = mutableListOf<JSONObject>()
    @Volatile var onAuthOk: (() -> Unit)? = null

    fun connect(auth: JSONObject?) {
        if (auth != null) pendingAuth = auth
        stopped = false
        val c = client
        if (c != null && c.isAlive()) {
            if (isAuthed) {
                if (auth == null || auth.optString("type") == "auth") return
                openSocket()
                return
            }
            return
        }
        if (connecting) return
        openSocket()
    }

    private fun ensureConnection() {
        if (stopped) return
        val c = client
        if (isAuthed && c != null && c.isAlive()) return
        if (connecting) return
        if (c != null && c.isAlive()) return
        val token = tokenProvider() ?: lastToken
        if (!token.isNullOrEmpty()) {
            pendingAuth = JSONObject().put("type", "auth").put("token", token)
            openSocket()
        } else if (pendingAuth != null) {
            openSocket()
        }
    }

    private fun chatIdOf(text: String): String {
        val m = try { JSONObject(text) } catch (e: Exception) { return "" }
        return if (m.optString("type") == "chat") m.optString("id") else ""
    }
    private var anonKeyCounter = 0
    private fun outboxKeyOf(text: String): String {
        val id = chatIdOf(text)
        return if (id.isNotEmpty()) "chat:" + id else "raw:" + (++anonKeyCounter)
    }

    private fun noteWritten(text: String) {
        val id = chatIdOf(text)
        if (id.isEmpty()) return
        synchronized(unackedIds) { unackedIds.add(id) }
        synchronized(writeEvents) { writeEvents.add(id to System.currentTimeMillis()) }
    }

    fun send(text: String): Boolean {
        if (stopped) return false
        val chatId = chatIdOf(text)
        if (chatId.isNotEmpty()) {
            val state = synchronized(outbox) {
                when {
                    outbox.containsKey("chat:" + chatId) -> 1
                    synchronized(unackedIds) { unackedIds.contains(chatId) } -> 2
                    else -> 0
                }
            }
            if (state == 1) { HLog.add("CHAT", "id=$chatId SUDAH di antrean — dedupe"); return true }
            if (state == 2) {
                HLog.add("CHAT", "id=$chatId SUDAH tertulis & menunggu ack — dedupe")
                synchronized(rearmEvents) { rearmEvents.add(chatId to System.currentTimeMillis()) }
                return true
            }
        }
        // v0.3.10 (cermin app): send() cuma mengantre — thread
        // penulis yang menulis socket, dari thread mana pun
        // send() dipanggil (termasuk thread bernama "main").
        val ready = isAuthed && client?.isAlive() == true
        synchronized(outbox) {
            outbox[outboxKeyOf(text)] = OutFrame(text, !ready)
            while (outbox.size > 100) {
                val eldest = outbox.keys.firstOrNull() ?: break
                outbox.remove(eldest)
            }
        }
        if (!ready) {
            HLog.add("CHAT", "id=$chatId masuk ANREAN outbox")
            ensureConnection()
        }
        kickDrain()
        return true
    }

    fun outboxCountFor(chatId: String): Int =
        synchronized(outbox) { if (outbox.containsKey("chat:" + chatId)) 1 else 0 }

    private fun flushOutbox() { kickDrain() }

    // Cermin drainOutbox app — berjalan HANYA di thread penulis.
    private fun drainOutbox() {
        val c = client ?: return
        if (!isAuthed) return
        var n = 0
        while (true) {
            if (client !== c) break
            val entry = synchronized(outbox) {
                val it = outbox.entries.firstOrNull()
                if (it == null) null else { val e = it.key to it.value; outbox.remove(it.key); e }
            } ?: break
            if (c.send(entry.second.text)) {
                noteWritten(entry.second.text)
                if (entry.second.queued) n++
            } else {
                synchronized(outbox) {
                    val rest = LinkedHashMap(outbox)
                    outbox.clear()
                    outbox[entry.first] = OutFrame(entry.second.text, true)
                    outbox.putAll(rest)
                }
                HLog.add("SVC", "flushOutbox: tulis GAGAL di tengah — sisa dikembalikan")
                break
            }
        }
        if (n > 0) HLog.add("SVC", "flushOutbox: $n frame terkirim")
    }

    fun isAlive(): Boolean = isAuthed && client?.isAlive() == true

    fun stop() {
        stopped = true
        connecting = false
        pingThread?.interrupt()
        stopWriter()
        client?.close()
    }

    // Simulasi kematian socket (fase kill-and-revive di tes):
    // tutup socket TCP mentahnya langsung (refleksi ke field privat
    // WsClient) TANPA lewat close() — close() adalah jalur "user
    // menutup" yang menekan onClosed (userClosed=true), sedangkan
    // kematian jaringan beneran (EOF/exception di readLoop) MEMICU
    // onClosed. Cuma cara kedua yang setia buat tes ini.
    fun killSocketForTest() {
        val c = client ?: return
        val f = c.javaClass.getDeclaredField("socket")
        f.isAccessible = true
        (f.get(c) as? java.net.Socket)?.close()
    }

    private fun openSocket() {
        openCount++
        val old = client
        client = null
        old?.close()
        connecting = true
        isAuthed = false
        synchronized(unackedIds) { unackedIds.clear() }
        HLog.add("NET", "membuka socket ke $wsUrl (open #$openCount)")
        lateinit var c: WsClient
        c = WsClient(wsUrl, object : WsClient.Listener {
            override fun onOpen() {
                connecting = false
                if (client !== c) { HLog.add("NET", "onOpen dari socket BASI — diabaikan"); return }
                HLog.add("NET", "socket TERBUKA — kirim auth (" + (pendingAuth?.optString("type") ?: "?") + ")")
                val auth = pendingAuth
                if (auth != null) {
                    postWrite {
                        if (client === c && !c.send(auth.toString())) {
                            HLog.add("NET", "kirim auth GAGAL di onOpen")
                        }
                    }
                }
            }
            override fun onMessage(text: String) {
                if (client !== c) return
                handleSvcMsg(text)
            }
            override fun onClosed(reason: String) {
                if (client !== c) { HLog.add("NET", "socket lama TUTUP ($reason) — diabaikan"); return }
                HLog.add("NET", "socket TUTUP: $reason")
                connecting = false
                isAuthed = false
                synchronized(unackedIds) { unackedIds.clear() }
                scheduleReconnect()
            }
        })
        c.onWriteError = {
            if (client === c) {
                HLog.add("NET", "tulis frame GAGAL (" + c.lastWriteError + ") — paksa reconnect")
                forceReconnect("tulis gagal")
            }
        }
        c.writeDispatcher = { r -> postWrite { r.run() } }
        lastClientRef = c
        client = c
        c.connect()
        startPingLoop(c)
    }

    private fun forceReconnect(why: String) {
        if (client == null) return
        forceReconnectCount++
        HLog.add("NET", "RECONNECT PAKSA ($why) #$forceReconnectCount")
        val token = tokenProvider() ?: lastToken
        if (!token.isNullOrEmpty()) {
            pendingAuth = JSONObject().put("type", "auth").put("token", token)
        }
        openSocket()
    }

    private fun startPingLoop(c: WsClient) {
        val t = thread(name = "d2cat-ping") {
            var lastGapLogAt = 0L
            while (!stopped && client === c) {
                try { Thread.sleep(25000) } catch (e: InterruptedException) { break }
                if (stopped || client !== c) break
                try {
                    if (!isAuthed) continue
                    val gap = if (lastPongAt > 0) System.currentTimeMillis() - lastPongAt else 0L
                    if (gap > 40000 && System.currentTimeMillis() - lastGapLogAt > 30000) {
                        lastGapLogAt = System.currentTimeMillis()
                        HLog.add("NET", "gap pong " + (gap / 1000) + "s (>40s) — koneksi mencurigakan")
                    }
                    if (gap > 70000) {
                        HLog.add("NET", "pong berhenti >70s → RECONNECT PAKSA (socket zombie)")
                        forceReconnect("pong berhenti >70s")
                        break
                    }
                    if (c.isAlive()) {
                        postWrite {
                            if (!stopped && client === c) {
                                val okSend = c.send(JSONObject().put("type", "ping").toString())
                                if (!okSend) {
                                    HLog.add("NET", "tulis ping GAGAL — paksa reconnect")
                                    forceReconnect("tulis ping gagal")
                                }
                            }
                        }
                    } else {
                        HLog.add("NET", "loop ping: socket sudah tidak hidup — berhenti")
                        break
                    }
                } catch (e: Exception) {
                    HLog.add("NET", "loop ping kena exception: " + (e.message ?: e.javaClass.simpleName) + " — loop LANJUT")
                }
            }
            HLog.add("NET", "loop ping selesai")
        }
        pingThread = t
    }

    private fun scheduleReconnect() {
        if (stopped) return
        val token = tokenProvider()
        if (token.isNullOrEmpty()) return
        HLog.add("NET", "jadwal reconnect dalam " + reconnectDelay + "ms")
        val delay = reconnectDelay
        reconnectDelay = minOf(15000L, (reconnectDelay * 1.5).toLong())
        thread {
            try { Thread.sleep(delay) } catch (e: InterruptedException) { return@thread }
            if (!stopped && !isAuthed) {
                HLog.add("NET", "reconnect: membuka socket baru pakai token")
                pendingAuth = JSONObject().put("type", "auth").put("token", token)
                openSocket()
            }
        }
    }

    private fun handleSvcMsg(text: String) {
        val m = try { JSONObject(text) } catch (e: Exception) { return }
        when (m.optString("type")) {
            "auth-ok" -> {
                isAuthed = true
                connecting = false
                authedUser = m.optString("username")
                reconnectDelay = 3000L
                lastPongAt = System.currentTimeMillis()
                val t = m.optString("token", "")
                if (t.isNotEmpty()) {
                    lastToken = t
                    // Sama seperti APK: pendingAuth dinormalisasi
                    // jadi frame token sesudah auth pertama berhasil.
                    pendingAuth = JSONObject().put("type", "auth").put("token", t)
                }
                HLog.add("AUTH", "auth-ok di service sebagai @" + (authedUser ?: ""))
                flushOutbox()
                onAuthOk?.invoke()
            }
            "auth-error" -> {
                HLog.add("AUTH", "auth-error di service: " + m.optString("error"))
                isAuthed = false
                connecting = false
                stopped = true
                synchronized(outbox) { outbox.clear() }
                synchronized(unackedIds) { unackedIds.clear() }
            }
            "chat-ack" -> {
                synchronized(acks) { acks.add(m) }
                val ackId = m.optString("id")
                if (ackId.isNotEmpty()) synchronized(unackedIds) { unackedIds.remove(ackId) }
            }
            "pong" -> { lastPongAt = System.currentTimeMillis() }
        }
    }
}
