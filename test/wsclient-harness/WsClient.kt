package harness
// WsClient diekstrak VERBATIM dari app/src/MainActivity.kt (v0.3.3).
// Shim platform (didokumentasikan, bukan perubahan logika):
//  1. android.util.Base64 -> java.util.Base64 (baris Sec-WebSocket-Key)
//  2. import java.io/java.net di bawah ini — di APK mereka tinggal
//     di header file MainActivity.kt dan dipakai bersama; di sini
//     harus dinyatakan di file ekstraknya.
// Selain itu byte-identik dengan sumber APK.
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.net.Socket
import java.net.URI
import java.util.Base64
import javax.net.ssl.SSLSocketFactory
import kotlin.concurrent.thread

class WsClient(private val url: String, private val listener: Listener) {
    interface Listener {
        fun onOpen()
        fun onMessage(text: String)
        fun onClosed(reason: String)
    }

    @Volatile private var running = false
    @Volatile private var userClosed = false
    // Kode tutup dari frame Close WebSocket (1000 normal, 4000 diganti
    // login lain, 4001 dipangkas server sebagai zombie, -1 = tidak ada
    // frame Close — koneksi putus di tengah jalan). Bukti penting buat
    // diagnosis "kok putus" — masuk ke Log aplikasi.
    @Volatile var closeCode: Int = -1
        private set
    // Dipanggil pas sebuah frame GAGAL ditulis (exception di socket).
    // v0.3.2 menelan kegagalan ini diam-diam di sendFrame — ping yang
    // gagal tulis kelihatan persis seperti ping yang terkirim, padahal
    // server tidak pernah menerimanya (pemangkas zombie 4001 di log
    // user 2026-12-09 adalah buktinya). Sekarang kegagalan tulis
    // SELALU bersuara lewat callback ini (service mencatatnya di Log).
    @Volatile var onWriteError: (() -> Unit)? = null
    // v0.3.9 (cermin app): deskripsi kegagalan tulis terakhir.
    @Volatile var lastWriteError: String = ""
    // v0.3.10 (cermin app): dispatcher tulis + catatan nama thread
    // pengeksekusi tiap tulisan frame (bukti vonis main-thread).
    @Volatile var writeDispatcher: ((Runnable) -> Unit)? = null
    val writeThreadNames = java.util.Collections.synchronizedList(mutableListOf<String>())
    @Volatile var lastWriteThreadName: String = ""
        private set
    private var socket: Socket? = null
    private var outStream: OutputStream? = null
    private val sendLock = Any()
    private val rnd = java.util.Random()

    fun connect() {
        thread {
            try {
                val uri = URI(url)
                val secure = uri.scheme == "wss"
                val host = uri.host ?: throw IOException("host kosong")
                val port = if (uri.port > 0) uri.port else if (secure) 443 else 80
                var path = if (uri.rawPath.isNullOrEmpty()) "/" else uri.rawPath
                if (uri.rawQuery != null) path += "?" + uri.rawQuery
                val sock: Socket = if (secure)
                    SSLSocketFactory.getDefault().createSocket(host, port) else Socket(host, port)
                socket = sock
                val input = BufferedInputStream(sock.getInputStream())
                val output = sock.getOutputStream()
                outStream = output
                val keyBytes = ByteArray(16); rnd.nextBytes(keyBytes)
                val key = Base64.getEncoder().encodeToString(keyBytes)
                val hostHdr = if (uri.port > 0) host + ":" + uri.port else host
                val req = "GET " + path + " HTTP/1.1\r\n" +
                    "Host: " + hostHdr + "\r\n" +
                    "Upgrade: websocket\r\n" +
                    "Connection: Upgrade\r\n" +
                    "Sec-WebSocket-Key: " + key + "\r\n" +
                    "Sec-WebSocket-Version: 13\r\n\r\n"
                output.write(req.toByteArray(Charsets.UTF_8)); output.flush()
                val hdr = StringBuilder()
                var last4 = 0
                while (true) {
                    val b = input.read()
                    if (b < 0) throw IOException("EOF saat handshake")
                    hdr.append(b.toChar())
                    last4 = (last4 shl 8) or b
                    if (last4 == 0x0D0A0D0A) break
                }
                if (!hdr.contains(" 101")) throw IOException("Handshake ditolak server")
                running = true
                listener.onOpen()
                try { readLoop(input) } catch (e: Exception) { /* jatuh ke closed */ }
                running = false
                if (!userClosed) listener.onClosed(
                    "Koneksi putus" + if (closeCode >= 0) " (kode tutup $closeCode)" else " (tanpa frame Close)"
                )
            } catch (e: Exception) {
                running = false
                if (!userClosed) listener.onClosed("Gagal konek: " + (e.message ?: "error"))
            }
        }
    }

    private fun readN(input: InputStream, n: Int): ByteArray {
        val buf = ByteArray(n)
        var off = 0
        while (off < n) {
            val r = input.read(buf, off, n - off)
            if (r < 0) throw IOException("EOF")
            off += r
        }
        return buf
    }

    private fun readLoop(input: InputStream) {
        val frag = ByteArrayOutputStream()
        while (running) {
            val b0 = input.read(); if (b0 < 0) break
            val b1 = input.read(); if (b1 < 0) break
            val fin = (b0 and 0x80) != 0
            val op = b0 and 0x0F
            var len = (b1 and 0x7F).toLong()
            if (len == 126L) {
                val x = readN(input, 2); len = ((x[0].toInt() and 0xFF) shl 8 or (x[1].toInt() and 0xFF)).toLong()
            } else if (len == 127L) {
                val x = readN(input, 8); len = 0
                for (bb in x) len = (len shl 8) or (bb.toInt() and 0xFF).toLong()
            }
            val masked = (b1 and 0x80) != 0
            val maskKey = if (masked) readN(input, 4) else null
            val payload = readN(input, len.toInt())
            if (maskKey != null) for (i in payload.indices)
                payload[i] = (payload[i].toInt() xor maskKey[i % 4].toInt()).toByte()
            when (op) {
                0 -> { frag.write(payload); if (fin) { listener.onMessage(String(frag.toByteArray(), Charsets.UTF_8)); frag.reset() } }
                1, 2 -> { if (fin) listener.onMessage(String(payload, Charsets.UTF_8)) else frag.write(payload) }
                9 -> {
                    val disp = writeDispatcher
                    if (disp != null) { val p = payload; disp(Runnable { sendFrame(0xA, p) }) }
                    else sendFrame(0xA, payload)
                }
                8 -> {
                    if (payload.size >= 2) {
                        closeCode = ((payload[0].toInt() and 0xFF) shl 8) or (payload[1].toInt() and 0xFF)
                    }
                    running = false; break
                }
            }
        }
    }

    // Return true HANYA kalau frame benar-benar tertulis ke socket.
    // Dulu kegagalan ditelan diam-diam (catch kosong) — pengirim tidak
    // pernah tahu pesannya hilang. Sekarang pemanggil yang memutuskan:
    // antrekan atau tandai gagal.
    fun send(text: String): Boolean = sendFrame(0x1, text.toByteArray(Charsets.UTF_8))

    // Socket dianggap hidup cuma kalau handshake sudah lewat dan loop baca
    // belum keluar (socket mati diam-diam di background → running=false
    // begitu loop baca kena EOF/error).
    fun isAlive(): Boolean {
        val s = socket
        return running && s != null && !s.isClosed
    }

    private fun sendFrame(op: Int, payload: ByteArray): Boolean {
        synchronized(sendLock) {
            val out = outStream ?: return false
            try {
                val mask = ByteArray(4); rnd.nextBytes(mask)
                val bos = ByteArrayOutputStream()
                bos.write(0x80 or op)
                val len = payload.size
                when {
                    len < 126 -> bos.write(0x80 or len)
                    len <= 0xFFFF -> { bos.write(0x80 or 126); bos.write((len shr 8) and 0xFF); bos.write(len and 0xFF) }
                    else -> { bos.write(0x80 or 127); for (i in 7 downTo 0) bos.write(((len.toLong() shr (8 * i)) and 0xFF).toInt()) }
                }
                bos.write(mask)
                for (i in payload.indices) bos.write(payload[i].toInt() xor mask[i % 4].toInt())
                val tn = Thread.currentThread().name
                lastWriteThreadName = tn
                synchronized(writeThreadNames) {
                    writeThreadNames.add(tn)
                    if (writeThreadNames.size > 2000) writeThreadNames.removeAt(0)
                }
                out.write(bos.toByteArray()); out.flush()
                return true
            } catch (e: Exception) {
                // JANGAN ditelan: kabari pemilik socket (service) —
                // dia yang mencatat + memutuskan reconnect. Frame
                // pong-reply (0xA) dikecualikan: itu balasan pasif,
                // gagalnya tidak berarti apa-apa.
                if (op == 0x1) {
                    var ftype = "?"
                    try {
                        val head = String(payload, 0, minOf(payload.size, 160), Charsets.UTF_8)
                        val m = Regex("\"type\"\\s*:\\s*\"([^\"]+)\"").find(head)
                        if (m != null) ftype = m.groupValues[1]
                    } catch (x: Exception) { }
                    lastWriteError = e.javaClass.simpleName + ": " + (e.message ?: "?") +
                        " (frame type=" + ftype + ", " + payload.size + " byte)"
                    try { onWriteError?.invoke() } catch (x: Exception) { }
                }
                return false
            }
        }
    }

    fun close() {
        userClosed = true
        running = false
        try { socket?.close() } catch (e: Exception) { }
    }
}
