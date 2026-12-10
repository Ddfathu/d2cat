package com.dfathu.d2cat

import android.app.Activity
import android.app.AlertDialog
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Person
import android.app.Service
import android.content.ClipData
import android.content.ClipboardManager
import android.content.ComponentName
import android.content.ContentProvider
import android.content.ContentValues
import android.content.Context
import android.content.Intent
import android.content.ServiceConnection
import android.content.SharedPreferences
import android.database.Cursor
import android.database.MatrixCursor
import android.content.pm.PackageManager
import android.content.pm.ServiceInfo
import android.graphics.Color
import android.graphics.drawable.GradientDrawable
import android.media.AudioAttributes
import android.media.AudioManager
import android.media.MediaPlayer
import android.media.RingtoneManager
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.os.Environment
import android.os.Handler
import android.os.IBinder
import android.os.Looper
import android.os.ParcelFileDescriptor
import android.provider.MediaStore
import android.provider.OpenableColumns
import android.provider.Settings
import android.util.Base64
import android.view.Gravity
import android.view.View
import android.view.ViewGroup
import android.view.WindowManager
import android.webkit.JavascriptInterface
import android.webkit.MimeTypeMap
import android.webkit.PermissionRequest
import android.webkit.WebChromeClient
import android.webkit.WebView
import android.widget.ArrayAdapter
import android.widget.BaseAdapter
import android.widget.Button
import android.widget.CheckBox
import android.widget.EditText
import android.widget.FrameLayout
import android.widget.ImageView
import android.widget.LinearLayout
import android.widget.ListView
import android.widget.TextView
import android.widget.Toast
import android.widget.VideoView
import org.json.JSONArray
import org.json.JSONObject
import org.xmlpull.v1.XmlPullParser
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.FileNotFoundException
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.net.HttpURLConnection
import java.net.Socket
import java.net.URI
import java.net.URL
import java.net.URLEncoder
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import javax.net.ssl.SSLSocketFactory
import kotlin.concurrent.thread

// ================= Klien WebSocket murni (tanpa library) =================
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
    // v0.3.9: deskripsi kegagalan tulis TERAKHIR (kelas exception +
    // pesan + tipe frame yang sedang ditulis). Sampai v0.3.8
    // exception-nya DITELAN di catch sendFrame — Log cuma bisa bilang
    // "tulis frame GAGAL" tanpa pernah tahu itu Broken pipe,
    // Connection reset, atau SSL error, padahal beda sebab = beda
    // obat. Service membaca field ini di dalam callback onWriteError.
    @Volatile var lastWriteError: String = ""
    // v0.3.10: dispatcher tulis — dipasang ChatService ke antrean
    // thread penulisnya ("d2cat-writer"). Satu-satunya tulisan yang
    // lahir di dalam WsClient sendiri adalah balasan Pong (op 0xA,
    // dari loop baca); kalau dispatcher terpasang, balasan itu pun
    // DISERAHKAN ke thread penulis — tidak ada lagi byte yang ditulis
    // ke socket dari thread mana pun selain penulis. Tanpa dispatcher
    // (pemakaian mentah) pong ditulis loop baca seperti dulu (thread
    // latar — tidak pernah thread utama).
    @Volatile var writeDispatcher: ((Runnable) -> Unit)? = null
    // v0.3.10: nama thread yang mengeksekusi TIAP tulisan frame —
    // bukti keras buat vonis "tulis di main thread" (harness JVM
    // menegaskan semua entri == "d2cat-writer"). Dibatasi 2000 entri
    // terakhir biar tidak tumbuh selamanya.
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
                val key = Base64.encodeToString(keyBytes, Base64.NO_WRAP)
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
                    // Balasan Pong: serahkan ke thread penulis kalau
                    // dispatcher terpasang (v0.3.10) — loop baca tidak
                    // menulis socket sendiri lagi.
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
                // v0.3.10: catat thread pengeksekusi tulisan ini.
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
                // v0.3.9: exception-nya sekarang DINAMAI (kelas +
                // pesan) dan tipe frame-nya ditebak dari payload —
                // Log berikutnya harus bisa memvonis sebab tulis
                // gagal tanpa tebakan.
                if (op == 0x1) {
                    var ftype = "?"
                    try {
                        val head = String(payload, 0, minOf(payload.size, 160), Charsets.UTF_8)
                        val m = Regex("\"type\"\\s*:\\s*\"([^\"]+)\"").find(head)
                        if (m != null) ftype = m.groupValues[1]
                    } catch (x: Exception) { /* abaikan */ }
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

// ================= Log aplikasi (layar Log di app) =================
// v0.3.2: build DIAGNOSTIK. Dua teori remote sudah gugur di tes HP
// user, jadi versi ini berhenti menebak: semua kejadian penting
// dicatat berstempel waktu di sini — service, socket (termasuk kode
// tutup), auth, reconnect, kirim chat + ack server, panggilan masuk/
// keluar langkah demi langkah, dan error dari halaman call. Log
// disimpan di file storage aplikasi (d2cat.log) + 300 baris terakhir
// di memori, jadi sesudah tes yang gagal user tinggal buka tab Log
// dan screenshot — buktinya tidak hilang pas activity dibuat ulang.
object D2Log {
    private const val MAX_LINES = 300
    private const val MAX_FILE = 256 * 1024
    private val lines = ArrayDeque<String>()
    private var logFile: java.io.File? = null
    private var sinceCheck = 0
    private val fmt = SimpleDateFormat("HH:mm:ss", Locale.getDefault())
    @Volatile var onNewLine: (() -> Unit)? = null

    fun init(ctx: Context) {
        if (logFile != null) return
        val f = java.io.File(ctx.filesDir, "d2cat.log")
        logFile = f
        try {
            if (f.exists()) {
                val tail = f.readLines().takeLast(MAX_LINES)
                synchronized(lines) { lines.addAll(tail) }
            }
        } catch (e: Exception) { /* file rusak → mulai bersih */ }
    }

    fun add(tag: String, msg: String) {
        val line = fmt.format(Date()) + " [" + tag + "] " + msg
        synchronized(lines) {
            lines.addLast(line)
            while (lines.size > MAX_LINES) lines.removeFirst()
            try {
                val f = logFile
                if (f != null) {
                    f.appendText(line + "\n")
                    // Cek ukuran sesekali: file kegedean → tulis ulang
                    // dari buffer memori (300 baris terakhir saja).
                    if (++sinceCheck >= 50) {
                        sinceCheck = 0
                        if (f.length() > MAX_FILE) f.writeText(lines.joinToString("\n") + "\n")
                    }
                }
            } catch (e: Exception) { /* log tidak boleh menjatuhkan app */ }
        }
        try { onNewLine?.invoke() } catch (e: Exception) { }
    }

    fun text(): String = synchronized(lines) { lines.joinToString("\n") }
    fun clear() {
        synchronized(lines) { lines.clear() }
        try { logFile?.writeText("") } catch (e: Exception) { }
    }
}

// ================= Activity utama =================
class MainActivity : Activity() {
    companion object {
        const val DEFAULT_SERVER = "https://d2cat.pages.dev"
        const val REQ_PERM = 77
        const val REQ_PICK = 91
        const val REQ_PICK_VISUAL = 92
    }

    private lateinit var prefs: SharedPreferences
    private val ui = Handler(Looper.getMainLooper())

    private lateinit var root: FrameLayout
    private lateinit var connectScr: LinearLayout
    private lateinit var bootScr: LinearLayout
    // v0.3.19: layar sambutan + daftar bertahap ala WA + buku telepon
    private lateinit var welcomeScr: LinearLayout
    private lateinit var regScr: LinearLayout
    private lateinit var contactsScr: LinearLayout
    private lateinit var homeScr: LinearLayout
    private lateinit var chatsPanel: LinearLayout
    private lateinit var onlinePanel: LinearLayout
    private lateinit var chatScr: LinearLayout
    private lateinit var callOverlay: FrameLayout
    private lateinit var incomingScr: FrameLayout
    private lateinit var logScr: LinearLayout
    private lateinit var logText: TextView
    private lateinit var logScroll: android.widget.ScrollView

    private lateinit var fServer: EditText
    private lateinit var fLoginId: EditText
    private lateinit var fLoginPw: EditText
    private lateinit var loginForm: LinearLayout
    private lateinit var connStatus: TextView

    // v0.3.19: field layar daftar bertahap (satu kolom dipakai
    // bergantian per langkah; nilainya disimpan di regNameV dst.)
    private lateinit var fRegStep: EditText
    private lateinit var regStepTitle: TextView
    private lateinit var regStepHint: TextView
    private lateinit var regStepLbl: TextView
    private lateinit var regUserStatus: TextView
    private lateinit var regStatus: TextView
    private lateinit var bRegNext: Button
    private var regStep = 1
    private var regNameV = ""
    private var regUserV = ""
    private var regEmailV = ""
    private var regPwV = ""
    private var regCheckSeq = 0
    // true selama percobaan auth yang berjalan adalah PENDAFTARAN
    // (auth-error harus balik ke layar daftar, bukan form login).
    private var fromRegistration = false

    private lateinit var homeTitle: TextView
    private lateinit var tabChatsLbl: TextView
    private lateinit var tabOnlineLbl: TextView
    private lateinit var tabChatsLine: View
    private lateinit var tabOnlineLine: View
    private lateinit var fNewChat: EditText
    private lateinit var chatsList: ListView
    private lateinit var usersTitle: TextView
    private lateinit var fDial: EditText
    private lateinit var usersList: ListView
    private val onlineUsers = mutableListOf<String>()
    private val onlineAdapter by lazy { OnlineAdapter() }
    private val convAdapter by lazy { ConvAdapter() }
    private val msgAdapter by lazy { MsgAdapter() }

    // ---------- v0.3.19: nama tampilan + buku telepon ----------
    // Nama profil orang lain (dari payload "names" server), kunci
    // lowercase username → nama. Dipersistensikan (prefs
    // "peernames") biar daftar chat langsung bernama pas app dibuka,
    // sebelum frame users pertama sampai.
    private val peerNames = mutableMapOf<String, String>()
    // Nama tampilan SAYA (null = belum punya → tampil @username).
    private var myDisplayName: String? = null
    // Kontak tersimpan: username kanonis + nama simpanan (bisa
    // diedit; bawaan = nama profil orangnya pas disimpan).
    data class Contact(val username: String, var savedName: String)
    private val contacts = mutableListOf<Contact>()
    private lateinit var contactsList: ListView
    private val contactsAdapter by lazy { ContactAdapter() }
    // Username yang lagi dicek buat DITAMBAH ke buku telepon
    // (hasilnya datang sebagai user-exists-result, seperti
    // pendingNewChat — dua flag ini tidak pernah jalan bareng).
    private var pendingContactCheck: String? = null

    private lateinit var chatTitle: TextView
    // v0.3.19: subjudul header chat — "@username" (+ "• online")
    // di bawah nama tampilan.
    private lateinit var chatSub: TextView
    private lateinit var chatAvatar: TextView
    private lateinit var chatList: ListView
    private lateinit var fMsg: EditText
    // v0.3.5: penampil media layar penuh (foto/video) + unduhan aktif
    private lateinit var mediaScr: FrameLayout
    private lateinit var mediaImg: ImageView
    private lateinit var mediaVideo: VideoView
    private val mediaDl = mutableSetOf<String>()

    // v0.3.6: pratinjau + keterangan sebelum kirim foto/video.
    // Pick disimpan di field cap* pas picker pulang; bubble + frame
    // chat BARU dibuat pas user menekan Kirim di pratinjau.
    private lateinit var capScr: FrameLayout
    private lateinit var capImg: ImageView
    private lateinit var capVideo: VideoView
    private lateinit var capTile: TextView
    private lateinit var fCap: EditText
    private var capPeer: String = ""
    private var capUri: String = ""
    private var capKind: String = ""
    private var capMime: String = ""
    private var capName: String = ""
    private var capSize: Long = 0

    private lateinit var incAvatar: TextView
    private lateinit var incName: TextView
    private lateinit var incKind: TextView

    private var svc: ChatService? = null
    private var svcBound = false
    private val svcConn = object : ServiceConnection {
        override fun onServiceConnected(name: ComponentName?, binder: IBinder?) {
            svc = (binder as? ChatService.LocalBinder)?.service()
            svcBound = true
            val p = pendingAuth
            if (p != null && !loggedOut) svc?.connect(serverBase, p)
            svc?.flushPendingToUi()
            syncFromService()
        }
        override fun onServiceDisconnected(name: ComponentName?) {
            svc = null; svcBound = false
        }
    }
    private var serverBase: String = DEFAULT_SERVER
    private var pendingAuth: JSONObject? = null
    private var authed = false
    private var connecting = false
    private var myName: String? = null
    private var loggedOut = false
    private var pendingAfterAuth: (() -> Unit)? = null

    // ---------- model percakapan (persisten lokal) ----------
    // v0.3.7: body jadi var — Edit mengubah teks/keterangan pesan
    // di tempat (dulu tidak pernah ada yang menulis ulang body).
    data class Msg(val mine: Boolean, var body: String, val ts: Long) {
        // Status centang ala WhatsApp buat pesan SENDIRI (v0.3.2),
        // digerakkan oleh chat-ack dari server — bukan tebakan UI:
        //   0 = 🕐 masih di antrean aplikasi, belum ada ack server
        //   1 = ✓  server menerima & mengantrekan (peer belum live)
        //   2 = ✓✓ server sudah menulis ke socket peer yang hidup
        //   3 = ⚠️ Gagal (ack "error" / tidak ada ack dalam 15 dtk /
        //       tidak ada sesi) — ketuk bubble buat kirim ulang
        //   4 = ✓✓ BIRU — peer sudah membuka percakapan (chat-read)
        var status: Int = 2
        // id unik per pesan, dikirim bareng frame chat; server
        // menggemakannya di chat-ack supaya bubble yang dicentang
        // PASTI bubble yang benar.
        var id: String = ""
        // v0.3.7: aksi pesan (tekan lama) — edited = teks/keterangan
        // pernah diubah pengirim (penanda "diedit" di bubble);
        // deleted = dihapus pengirim buat semua orang → bubble jadi
        // placeholder "🚫 …menghapus pesan ini". Keduanya key off id.
        var edited: Boolean = false
        var deleted: Boolean = false
        // v0.3.9: entri catatan panggilan (bubble SISTEM, bukan pesan
        // chat): callKind = "" (pesan biasa) | "missed" | "declined";
        // callMode = "voice" | "video". Dicatat SERVER (frame
        // call-log) — klien cuma menyimpan + menampilkan. Tidak ada
        // centang, tidak ada menu tekan-lama buat entri ini.
        var callKind: String = ""
        var callMode: String = ""
        val failed: Boolean get() = status == 3
        // v0.3.5: lampiran (foto/video/file umum). mediaId diisi
        // server pas upload selesai (POST /api/upload) — frame chat
        // baru dikirim SESUDAH itu, jadi media yang dikirim ke peer
        // offline tetap sampai utuh dari antrean server. mediaId
        // kosong + mediaKind terisi = upload belum selesai/gagal.
        var mediaId: String = ""
        var mediaKind: String = ""   // "image" | "video" | "file"
        var mediaMime: String = ""
        var mediaName: String = ""   // nama file asli (kind "file")
        var mediaSize: Long = 0
        // Uri lokal (content:// hasil picker) — cuma hidup di sesi
        // ini, tidak dipersistensikan (izin picker tidak permanen).
        @Transient var localUri: String = ""
        // Progres upload 0..99 pas lagi jalan; -1 = tidak upload.
        @Transient var uploadPct: Int = -1
    }
    class Conv {
        val msgs = mutableListOf<Msg>()
        var unread = 0
        // v0.3.9: penghitung panggilan tak terjawab — TERPISAH dari
        // unread (badge-nya merah 📞, siklus hidupnya sama: naik pas
        // catatan missed masuk, bersih pas percakapan dibuka).
        var missed = 0
        fun lastTs(): Long = msgs.lastOrNull()?.ts ?: 0L
    }
    private val conversations = mutableMapOf<String, Conv>()
    private var convOrder = listOf<String>()
    private var currentPeer: String? = null
    private var pendingNewChat: String? = null

    private var incomingFrom: String? = null
    private var incomingMode: String = "voice"
    private var incomingOfferJson: String? = null

    private var pendingCallTo: String? = null
    private var pendingCallMode: String = "voice"
    // Watchdog panggilan keluar: call-start yang 10 dtk tidak dijawab
    // call-ok/call-failed TIDAK BOLEH menggantung UI selamanya.
    private var callWatchdog: Runnable? = null

    // id pesan keluar + timer tunggu ack (15 dtk tanpa ack → ⚠️ Gagal)
    private var msgCounter = 0
    private val ackTimers = mutableMapOf<String, Runnable>()

    private var callWebView: WebView? = null
    private var callPeer: String? = null
    private var callMode: String = "voice"
    private var callRole: String = ""
    private var pendingPermAction: (() -> Unit)? = null

    // ---------- helper UI ----------
    private fun dp(v: Int): Int = (v * resources.displayMetrics.density).toInt()
    private fun colLp(h: Int = ViewGroup.LayoutParams.WRAP_CONTENT): LinearLayout.LayoutParams {
        val lp = LinearLayout.LayoutParams(ViewGroup.LayoutParams.MATCH_PARENT, h)
        lp.setMargins(0, dp(4), 0, dp(4)); return lp
    }
    private fun mkEdit(hint: String, pw: Boolean = false): EditText {
        val e = EditText(this)
        e.hint = hint
        if (pw) e.inputType = android.text.InputType.TYPE_CLASS_TEXT or android.text.InputType.TYPE_TEXT_VARIATION_PASSWORD
        e.setSingleLine(true)
        styleEdit(e)
        return e
    }
    private fun mkBtn(text: String, color: Int = Color.rgb(0, 168, 132)): Button {
        val b = Button(this); b.text = text; b.setBackgroundColor(color); b.setTextColor(Color.WHITE); return b
    }
    private fun mkTitle(text: String, size: Float = 18f): TextView {
        val t = TextView(this); t.text = text; t.textSize = size; t.setPadding(0, dp(6), 0, dp(6))
        t.setTextColor(WA_TEXT)
        return t
    }

    // ---------- palet WhatsApp (v0.3.14: DUA tema) ----------
    // darkTheme=true → palet gelap WA (tampilan bawaan sejak
    // v0.1, default); false → palet terang WA. Pilihan disimpan
    // di prefs "themeDark". Semua warna UI membaca getter ini —
    // ganti tema cukup recreate() activity (toggleTheme), tidak
    // ada pewarnaan ulang satu-satu.
    private var darkTheme: Boolean = true
    private val WA_HEAD: Int get() = if (darkTheme) Color.rgb(31, 44, 52) else Color.rgb(240, 242, 245)       // header
    private val WA_BG: Int get() = if (darkTheme) Color.rgb(17, 27, 33) else Color.rgb(255, 255, 255)         // latar utama
    private val WA_CHAT_BG: Int get() = if (darkTheme) Color.rgb(11, 20, 26) else Color.rgb(239, 234, 226)    // latar chat
    private val WA_BUBBLE_ME: Int get() = if (darkTheme) Color.rgb(0, 92, 75) else Color.rgb(217, 253, 211)   // bubble saya
    private val WA_BUBBLE_PEER: Int get() = if (darkTheme) Color.rgb(31, 44, 52) else Color.rgb(255, 255, 255) // bubble peer
    private val WA_ACCENT: Int get() = Color.rgb(0, 168, 132)    // #00a884 hijau WA — sama di dua tema
    private val WA_TEXT: Int get() = if (darkTheme) Color.rgb(233, 237, 239) else Color.rgb(17, 27, 33)       // teks
    private val WA_MUTED: Int get() = if (darkTheme) Color.rgb(134, 150, 160) else Color.rgb(102, 119, 129)   // teks redup
    private val WA_INPUT: Int get() = if (darkTheme) Color.rgb(42, 57, 66) else Color.rgb(240, 242, 245)      // pill input
    // Warna pembantu yang dulu literal berserakan di pemanggil:
    private val TH_INACTIVE: Int get() = if (darkTheme) Color.rgb(55, 66, 72) else Color.rgb(134, 150, 160)   // tombol/track nonaktif
    private val TH_TICK: Int get() = if (darkTheme) Color.rgb(170, 182, 188) else Color.rgb(102, 119, 129)    // centang + jam di bubble
    private val TH_ERR: Int get() = if (darkTheme) Color.rgb(255, 123, 114) else Color.rgb(211, 47, 47)       // merah muda gagal (bubble sistem)
    private val TH_ERR_TICK: Int get() = if (darkTheme) Color.rgb(255, 138, 128) else Color.rgb(211, 47, 47)  // merah gagal (centang)
    private val TH_TILE: Int get() = if (darkTheme) Color.rgb(38, 50, 56) else Color.rgb(233, 237, 239)       // latar tile foto sebelum termuat

    private fun styleEdit(e: EditText) {
        val d = GradientDrawable(); d.cornerRadius = dp(10).toFloat(); d.setColor(WA_HEAD)
        e.background = d
        e.setTextColor(WA_TEXT); e.setHintTextColor(WA_MUTED)
        e.setPadding(dp(12), dp(10), dp(12), dp(10))
    }
    private fun avatarColor(name: String): Int {
        val palette = intArrayOf(
            Color.rgb(0, 168, 132), Color.rgb(2, 132, 199), Color.rgb(147, 51, 234),
            Color.rgb(219, 39, 119), Color.rgb(234, 88, 12), Color.rgb(65, 105, 225),
            Color.rgb(16, 145, 178), Color.rgb(190, 24, 93)
        )
        return palette[(name.hashCode() and 0x7fffffff) % palette.size]
    }
    private fun mkAvatar(name: String, sizeDp: Int, textSp: Float): TextView {
        val t = TextView(this)
        t.text = name.firstOrNull()?.uppercaseChar()?.toString() ?: "?"
        t.textSize = textSp; t.setTextColor(Color.WHITE); t.gravity = Gravity.CENTER
        val d = GradientDrawable(); d.shape = GradientDrawable.OVAL; d.setColor(avatarColor(name))
        t.background = d
        t.layoutParams = LinearLayout.LayoutParams(dp(sizeDp), dp(sizeDp))
        return t
    }
    private fun toast(s: String) { runOnUiThread { Toast.makeText(this, s, Toast.LENGTH_LONG).show() } }
    private fun wsUrl(): String =
        serverBase.replaceFirst("https://", "wss://").replaceFirst("http://", "ws://").trimEnd('/') + "/ws"

    private fun fmtTime(ts: Long): String =
        SimpleDateFormat("HH:mm", Locale.getDefault()).format(Date(if (ts > 0) ts else System.currentTimeMillis()))

    // ---------- persistensi percakapan di SharedPreferences (JSON) ----------
    private fun loadConvs() {
        conversations.clear()
        try {
            val raw = prefs.getString("convs", null) ?: return
            val rootObj = JSONObject(raw)
            val keys = rootObj.keys()
            while (keys.hasNext()) {
                val peer = keys.next()
                val o = rootObj.getJSONObject(peer)
                val conv = Conv()
                conv.unread = o.optInt("unread", 0)
                conv.missed = o.optInt("missed", 0)
                val arr = o.optJSONArray("msgs") ?: JSONArray()
                for (i in 0 until arr.length()) {
                    val m = arr.getJSONArray(i)
                    val mm = Msg(m.optInt(0) == 1, m.optString(1), m.optLong(2))
                    // elemen: [0]=mine [1]=body [2]=ts [3]=failed lama
                    // [4]=status centang (v0.3.2) [5]=id pesan (v0.3.2)
                    // [6]=mediaId [7]=mediaKind [8]=mediaMime
                    // [9]=mediaName [10]=mediaSize (v0.3.5, opsional —
                    // array lama yang lebih pendek tetap terbaca)
                    val legacyFailed = m.optInt(3, 0) == 1
                    mm.status = if (m.length() > 4) m.optInt(4, 2) else if (legacyFailed) 3 else 2
                    mm.id = if (m.length() > 5) m.optString(5, "") else ""
                    if (m.length() > 10) {
                        mm.mediaId = m.optString(6, "")
                        mm.mediaKind = m.optString(7, "")
                        mm.mediaMime = m.optString(8, "")
                        mm.mediaName = m.optString(9, "")
                        mm.mediaSize = m.optLong(10, 0)
                    }
                    // v0.3.7: [11]=edited [12]=deleted (opsional)
                    if (m.length() > 11) mm.edited = m.optInt(11, 0) == 1
                    if (m.length() > 12) mm.deleted = m.optInt(12, 0) == 1
                    // v0.3.9: [13]=callKind [14]=callMode (opsional) —
                    // entri catatan panggilan (bubble sistem).
                    if (m.length() > 13) mm.callKind = m.optString(13, "")
                    if (m.length() > 14) mm.callMode = m.optString(14, "")
                    // Pesan sendiri yang pas app mati masih 🕐 (belum ada
                    // ack): nasibnya tidak bisa dibuktikan lagi → tandai
                    // GAGAL biar user bisa ketuk kirim ulang, jangan
                    // digantung seolah masih mengantre selamanya.
                    if (mm.mine && mm.status == 0) mm.status = 3
                    conv.msgs.add(mm)
                }
                conversations[peer] = conv
            }
        } catch (e: Exception) { /* data rusak → mulai bersih */ }
        rebuildConvOrder()
    }

    private fun saveConvs() {
        try {
            val rootObj = JSONObject()
            for ((peer, conv) in conversations) {
                val arr = JSONArray()
                for (m in conv.msgs) {
                    arr.put(JSONArray().put(if (m.mine) 1 else 0).put(m.body).put(m.ts)
                        .put(if (m.failed) 1 else 0).put(m.status).put(m.id)
                        .put(m.mediaId).put(m.mediaKind).put(m.mediaMime)
                        .put(m.mediaName).put(m.mediaSize)
                        // v0.3.7: [11]=edited [12]=deleted — ekor array,
                        // data lama yang lebih pendek tetap terbaca.
                        .put(if (m.edited) 1 else 0).put(if (m.deleted) 1 else 0)
                        // v0.3.9: [13]=callKind [14]=callMode.
                        .put(m.callKind).put(m.callMode))
                }
                rootObj.put(peer, JSONObject().put("unread", conv.unread)
                    .put("missed", conv.missed).put("msgs", arr))
            }
            prefs.edit().putString("convs", rootObj.toString()).apply()
        } catch (e: Exception) { /* abaikan */ }
    }

    private fun rebuildConvOrder() {
        convOrder = conversations.entries
            .filter { it.value.msgs.isNotEmpty() }
            .sortedByDescending { it.value.lastTs() }
            .map { it.key }
    }

    // ---------- v0.3.19: nama tampilan (persistensi + resolusi) ----------
    private fun loadPeerNames() {
        peerNames.clear()
        try {
            val raw = prefs.getString("peernames", null) ?: return
            val o = JSONObject(raw)
            val keys = o.keys()
            while (keys.hasNext()) {
                val k = keys.next()
                val v = o.optString(k, "")
                if (v.isNotEmpty()) peerNames[k] = v
            }
        } catch (e: Exception) { /* data rusak → mulai bersih */ }
    }

    private fun savePeerNames() {
        try {
            val o = JSONObject()
            for ((k, v) in peerNames) o.put(k, v)
            prefs.edit().putString("peernames", o.toString()).apply()
        } catch (e: Exception) { /* abaikan */ }
    }

    // Catat nama profil seseorang (dari payload server). null/kosong
    // = orangnya tidak punya nama → entri dibuang (jatuh ke username).
    private fun rememberProfileName(username: String, name: String?) {
        if (username.isEmpty()) return
        val k = username.lowercase()
        val clean = name?.trim()?.takeIf { it.isNotEmpty() }
        if (clean == null) {
            if (peerNames.remove(k) != null) savePeerNames()
        } else if (peerNames[k] != clean) {
            peerNames[k] = clean
            savePeerNames()
        }
    }

    // Nama yang ditampilkan buat seseorang: nama simpanan di buku
    // telepon menang, lalu nama profilnya, terakhir username apa
    // adanya (perilaku lama buat akun tanpa nama).
    private fun displayNameOf(peer: String): String {
        val k = peer.lowercase()
        contacts.firstOrNull { it.username.lowercase() == k }
            ?.savedName?.takeIf { it.isNotEmpty() }?.let { return it }
        peerNames[k]?.let { return it }
        return peer
    }

    // ---------- v0.3.19: buku telepon (persistensi lokal) ----------
    private fun loadContacts() {
        contacts.clear()
        try {
            val raw = prefs.getString("contacts", null) ?: return
            val arr = JSONArray(raw)
            for (i in 0 until arr.length()) {
                val o = arr.getJSONObject(i)
                val u = o.optString("u", "")
                if (u.isNotEmpty()) contacts.add(Contact(u, o.optString("n", "")))
            }
        } catch (e: Exception) { /* data rusak → mulai bersih */ }
        contacts.sortBy { displayNameOf(it.username).lowercase() }
    }

    private fun saveContacts() {
        try {
            val arr = JSONArray()
            for (c in contacts) arr.put(JSONObject().put("u", c.username).put("n", c.savedName))
            prefs.edit().putString("contacts", arr.toString()).apply()
        } catch (e: Exception) { /* abaikan */ }
        contacts.sortBy { displayNameOf(it.username).lowercase() }
        if (::contactsList.isInitialized) contactsAdapter.notifyDataSetChanged()
    }

    private fun contactOf(username: String): Contact? =
        contacts.firstOrNull { it.username.equals(username, ignoreCase = true) }

    // Simpan/perbarui kontak. Nama simpanan kosong → pakai nama
    // profil orangnya (kalau sudah ketahuan), else username.
    private fun saveContact(username: String, savedName: String) {
        val nm = savedName.trim().ifEmpty { peerNames[username.lowercase()] ?: username }
        val ex = contactOf(username)
        if (ex != null) ex.savedName = nm else contacts.add(Contact(username, nm))
        saveContacts()
        convAdapter.notifyDataSetChanged()
    }

    private fun convOf(peer: String): Conv = conversations.getOrPut(peer) { Conv() }

    private fun addMsg(peer: String, mine: Boolean, body: String, ts: Long, id: String = "",
                       mediaId: String = "", mediaKind: String = "", mediaMime: String = "",
                       mediaName: String = "", mediaSize: Long = 0, localUri: String = ""): Msg {
        val conv = convOf(peer)
        val msg = Msg(mine, body, ts)
        msg.id = id
        msg.mediaId = mediaId; msg.mediaKind = mediaKind; msg.mediaMime = mediaMime
        msg.mediaName = mediaName; msg.mediaSize = mediaSize; msg.localUri = localUri
        if (mine) msg.status = 0 // 🕐 sampai chat-ack server datang
        conv.msgs.add(msg)
        if (!mine && currentPeer != peer) conv.unread++
        if (currentPeer == peer && chatScr.visibility == View.VISIBLE) conv.unread = 0
        saveConvs()
        rebuildConvOrder()
        convAdapter.notifyDataSetChanged()
        if (currentPeer == peer && chatScr.visibility == View.VISIBLE) refreshChat()
        return msg
    }

    // v0.3.9: label entri catatan panggilan (bubble sistem + cuplikan
    // daftar) — SATU sumber teks buat dua tempat itu.
    private fun callLogLabel(m: Msg): String {
        val kind = if (m.callMode == "video") "Panggilan video" else "Panggilan suara"
        return if (m.callKind == "declined") "$kind ditolak" else "$kind tak terjawab"
    }

    // v0.3.9: simpan catatan panggilan dari server (frame call-log)
    // sebagai entri bubble-sistem di percakapan peer-nya. "missed"
    // (saya penerima) menaikkan penghitung missed percakapan —
    // TERPISAH dari unread — kecuali percakapannya lagi dibuka;
    // "declined" (saya penelepon) tidak menaikkan apa-apa.
    private fun addCallLog(peer: String, outcome: String, mode: String, ts: Long) {
        val conv = convOf(peer)
        val msg = Msg(outcome == "declined", "", ts)
        msg.callKind = outcome
        msg.callMode = mode
        conv.msgs.add(msg)
        val viewing = currentPeer == peer && chatScr.visibility == View.VISIBLE
        if (outcome == "missed" && !viewing) conv.missed++
        saveConvs()
        rebuildConvOrder()
        convAdapter.notifyDataSetChanged()
        if (viewing) refreshChat()
    }

    // Centang ringkas buat SATU pesan — SATU-SATUNYA sumber tampilan
    // centang di semua tempat (bubble + cuplikan daftar), selalu
    // dibaca dari status pesan yang sebenarnya.
    private fun tickOf(m: Msg): String = when (m.status) {
        0 -> "🕐"
        1 -> "✓"
        2 -> "✓✓"
        4 -> "✓✓"
        else -> "⚠️"
    }

    // Cuplikan pesan terakhir buat daftar percakapan: teksnya dari
    // pesan terakhir yang SEBENARNYA (media → label media), dan
    // centangnya diturunkan dari status pesan itu juga — bukan
    // potret terpisah yang membeku pas kirim (bug v0.3.4: daftar
    // selamanya menampilkan "✓ " tunggal hardcode di getView sini,
    // sementara ack yang menaikkan status pesan tidak pernah
    // tercermin karena awalan itu tidak membaca status sama sekali).
    private fun snippetOf(m: Msg): String {
        // v0.3.9: entri catatan panggilan → cuplikan labelnya, tanpa
        // centang (bukan pesan chat).
        if (m.callKind.isNotEmpty()) return "📞 " + callLogLabel(m)
        // v0.3.7: pesan terhapus → cuplikan placeholder, tanpa
        // centang (pesannya sudah tidak ada isinya).
        if (m.deleted) return if (m.mine) "🚫 Kamu menghapus pesan ini" else "🚫 Pesan ini telah dihapus"
        // v0.3.6: media berketerangan → label media + keterangannya
        // ("📷 liburan kemarin"), biar daftar depan langsung kebaca.
        val base = if (m.mediaKind.isNotEmpty()) {
            val label = when (m.mediaKind) {
                "image" -> "📷 Foto"
                "video" -> "🎬 Video"
                else -> "📄 " + m.mediaName.ifEmpty { "File" }
            }
            if ((m.mediaKind == "image" || m.mediaKind == "video") && m.body.isNotEmpty())
                label + " " + m.body
            else label
        } else m.body
        return (if (m.mine) tickOf(m) + " " else "") + base
    }

    private fun fmtSize(n: Long): String = when {
        n < 1024 -> "$n B"
        n < 1024 * 1024 -> String.format(Locale.US, "%.1f KB", n / 1024.0)
        else -> String.format(Locale.US, "%.1f MB", n / 1048576.0)
    }

    // ---------- adapter daftar percakapan ----------
    inner class ConvAdapter : BaseAdapter() {
        override fun getCount(): Int = convOrder.size
        override fun getItem(position: Int): Any = convOrder[position]
        override fun getItemId(position: Int): Long = position.toLong()
        override fun getView(position: Int, convertView: View?, parent: ViewGroup?): View {
            val peer = convOrder[position]
            val conv = conversations[peer]
            // Baris ala WA: avatar lingkaran + nama bold + cuplikan redup,
            // kanan: jam (hijau kalau ada yang belum dibaca) + badge hijau.
            val row = LinearLayout(this@MainActivity)
            row.orientation = LinearLayout.HORIZONTAL
            row.gravity = Gravity.CENTER_VERTICAL
            row.setPadding(dp(12), dp(10), dp(12), dp(10))
            row.addView(mkAvatar(peer, 48, 20f))
            val mid = LinearLayout(this@MainActivity)
            mid.orientation = LinearLayout.VERTICAL
            mid.setPadding(dp(12), 0, dp(8), 0)
            val line1 = TextView(this@MainActivity)
            line1.textSize = 16f
            line1.setTextColor(WA_TEXT)
            line1.setTypeface(null, android.graphics.Typeface.BOLD)
            // v0.3.19: nama tampilan (kontak > profil > username);
            // "@username" pindah ke awal baris cuplikan.
            val dn = displayNameOf(peer)
            line1.text = dn
            val line2 = TextView(this@MainActivity)
            line2.textSize = 13f
            line2.setTextColor(WA_MUTED)
            val last = conv?.msgs?.lastOrNull()
            // v0.3.5: cuplikan + centang SELALU diturunkan dari pesan
            // terakhir yang sebenarnya (snippetOf membaca status live
            // pesan itu) — pas ack/chat-read menaikkan status, baris
            // ini ikut naik karena adapter di-notify di handler ack,
            // dan pas daftar dirender ulang (termasuk habis restart,
            // dari status yang terpersistensi) hasilnya sama.
            line2.text = if (last == null) "" else
                (if (dn != peer) "@" + peer + " • " else "") + snippetOf(last)
            line2.maxLines = 1
            mid.addView(line1); mid.addView(line2)
            row.addView(mid, LinearLayout.LayoutParams(0, -2, 1f))
            val right = LinearLayout(this@MainActivity)
            right.orientation = LinearLayout.VERTICAL
            right.gravity = Gravity.END
            val unread = conv?.unread ?: 0
            val timeT = TextView(this@MainActivity)
            timeT.textSize = 12f
            timeT.setTextColor(if (unread > 0) WA_ACCENT else WA_MUTED)
            timeT.text = fmtTime(conv?.lastTs() ?: 0)
            right.addView(timeT)
            if (unread > 0) {
                val badge = TextView(this@MainActivity)
                badge.text = unread.toString(); badge.textSize = 11f
                badge.setTextColor(Color.WHITE); badge.gravity = Gravity.CENTER
                val bd = GradientDrawable(); bd.shape = GradientDrawable.OVAL; bd.setColor(WA_ACCENT)
                badge.background = bd
                val wrapB = LinearLayout(this@MainActivity); wrapB.gravity = Gravity.END
                val blp = LinearLayout.LayoutParams(dp(20), dp(20)); blp.topMargin = dp(4)
                wrapB.addView(badge, blp)
                right.addView(wrapB)
            }
            // v0.3.9: badge panggilan tak terjawab — pil MERAH
            // "📞 n" di bawah badge unread (atau di tempatnya kalau
            // unread kosong). Bersih pas percakapan dibuka (openChat).
            val missed = conv?.missed ?: 0
            if (missed > 0) {
                val mbadge = TextView(this@MainActivity)
                mbadge.text = "📞 " + missed; mbadge.textSize = 11f
                mbadge.setTextColor(Color.WHITE); mbadge.gravity = Gravity.CENTER
                mbadge.setPadding(dp(6), 0, dp(6), 0)
                val mbd = GradientDrawable()
                mbd.cornerRadius = dp(10).toFloat()
                mbd.setColor(Color.rgb(224, 30, 38))
                mbadge.background = mbd
                val wrapM = LinearLayout(this@MainActivity); wrapM.gravity = Gravity.END
                val mlp = LinearLayout.LayoutParams(-2, dp(20)); mlp.topMargin = dp(4)
                wrapM.addView(mbadge, mlp)
                right.addView(wrapM)
            }
            row.addView(right)
            return row
        }
    }

    // ---------- adapter daftar online (avatar + nama, gaya WA) ----------
    inner class OnlineAdapter : BaseAdapter() {
        override fun getCount(): Int = onlineUsers.size
        override fun getItem(position: Int): Any = onlineUsers[position]
        override fun getItemId(position: Int): Long = position.toLong()
        override fun getView(position: Int, convertView: View?, parent: ViewGroup?): View {
            val name = onlineUsers[position]
            val row = LinearLayout(this@MainActivity)
            row.orientation = LinearLayout.HORIZONTAL
            row.gravity = Gravity.CENTER_VERTICAL
            row.setPadding(dp(12), dp(10), dp(12), dp(10))
            row.addView(mkAvatar(name, 44, 18f))
            // v0.3.19: nama tampilan besar + "@username" kecil di
            // bawahnya (kalau orangnya punya nama); tanpa nama →
            // persis tampilan lama.
            val mid = LinearLayout(this@MainActivity)
            mid.orientation = LinearLayout.VERTICAL
            mid.setPadding(dp(12), 0, 0, 0)
            val dn = displayNameOf(name)
            val nameT = TextView(this@MainActivity)
            nameT.textSize = 16f
            nameT.setTextColor(WA_TEXT)
            nameT.text = dn
            mid.addView(nameT)
            if (dn != name) {
                val subT = TextView(this@MainActivity)
                subT.textSize = 12.5f
                subT.setTextColor(WA_MUTED)
                subT.text = "@" + name
                mid.addView(subT)
            }
            row.addView(mid)
            return row
        }
    }

    // ---------- v0.3.19: adapter buku telepon ----------
    inner class ContactAdapter : BaseAdapter() {
        override fun getCount(): Int = contacts.size
        override fun getItem(position: Int): Any = contacts[position]
        override fun getItemId(position: Int): Long = position.toLong()
        override fun getView(position: Int, convertView: View?, parent: ViewGroup?): View {
            val c = contacts[position]
            val row = LinearLayout(this@MainActivity)
            row.orientation = LinearLayout.HORIZONTAL
            row.gravity = Gravity.CENTER_VERTICAL
            row.setPadding(dp(12), dp(10), dp(12), dp(10))
            row.addView(mkAvatar(c.username, 48, 20f))
            val mid = LinearLayout(this@MainActivity)
            mid.orientation = LinearLayout.VERTICAL
            mid.setPadding(dp(12), 0, dp(8), 0)
            val line1 = TextView(this@MainActivity)
            line1.textSize = 16f
            line1.setTextColor(WA_TEXT)
            line1.setTypeface(null, android.graphics.Typeface.BOLD)
            line1.text = c.savedName.ifEmpty { displayNameOf(c.username) }
            val line2 = TextView(this@MainActivity)
            line2.textSize = 13f
            line2.setTextColor(WA_MUTED)
            val online = onlineUsers.any { it.equals(c.username, ignoreCase = true) }
            line2.text = "@" + c.username + if (online) " • online" else ""
            mid.addView(line1); mid.addView(line2)
            row.addView(mid, LinearLayout.LayoutParams(0, -2, 1f))
            fun chip(emoji: String, mode: String): TextView {
                val t = TextView(this@MainActivity)
                t.text = emoji; t.textSize = 15f; t.gravity = Gravity.CENTER
                t.setPadding(dp(9), dp(4), dp(9), dp(4))
                val bg = GradientDrawable(); bg.cornerRadius = dp(14).toFloat(); bg.setColor(WA_ACCENT)
                t.background = bg
                t.setOnClickListener { initiateCall(c.username, mode) }
                return t
            }
            row.addView(chip("📞", "voice"))
            val vLp = LinearLayout.LayoutParams(-2, -2); vLp.marginStart = dp(8)
            row.addView(chip("🎥", "video"), vLp)
            return row
        }
    }

    // ---------- adapter pesan (bubble WA, kanan hijau = saya) ----------
    inner class MsgAdapter : BaseAdapter() {
        override fun getCount(): Int = currentPeer?.let { conversations[it]?.msgs?.size } ?: 0
        override fun getItem(position: Int): Any = Unit
        override fun getItemId(position: Int): Long = position.toLong()
        override fun getView(position: Int, convertView: View?, parent: ViewGroup?): View {
            val peer = currentPeer
            val m = peer?.let { conversations[it]?.msgs?.getOrNull(position) }
            // v0.3.9: entri catatan panggilan → bubble SISTEM di
            // TENGAH: pil kecil gelap, ikon telepon + label merah
            // muda + jam. Bukan bubble chat — tanpa centang, tanpa
            // menu tekan-lama (listener-nya melewatkan entri ini).
            if (m != null && m.callKind.isNotEmpty()) {
                val swrap = LinearLayout(this@MainActivity)
                swrap.orientation = LinearLayout.HORIZONTAL
                swrap.gravity = Gravity.CENTER
                swrap.setPadding(dp(8), dp(5), dp(8), dp(5))
                val stv = TextView(this@MainActivity)
                stv.text = "📞 " + callLogLabel(m) + " • " + fmtTime(m.ts)
                stv.textSize = 12.5f
                stv.setTextColor(TH_ERR)
                stv.setPadding(dp(10), dp(5), dp(10), dp(5))
                val sbg = GradientDrawable()
                sbg.cornerRadius = dp(10).toFloat()
                sbg.setColor(WA_BUBBLE_PEER)
                stv.background = sbg
                swrap.addView(stv, LinearLayout.LayoutParams(-2, -2))
                return swrap
            }
            // v0.3.7: pesan terhapus (buat semua orang) → bubble
            // placeholder miring redup ala WA, tanpa centang/media.
            if (m != null && m.deleted) {
                val dwrap = LinearLayout(this@MainActivity)
                dwrap.orientation = LinearLayout.HORIZONTAL
                dwrap.setPadding(dp(8), dp(3), dp(8), dp(3))
                val dtv = TextView(this@MainActivity)
                dtv.text = if (m.mine) "🚫 Kamu menghapus pesan ini" else "🚫 Pesan ini telah dihapus"
                dtv.textSize = 14f
                dtv.setTextColor(WA_MUTED)
                dtv.setTypeface(null, android.graphics.Typeface.ITALIC)
                dtv.setPadding(dp(12), dp(8), dp(12), dp(8))
                dtv.maxWidth = (resources.displayMetrics.widthPixels * 0.78).toInt()
                val dbg = GradientDrawable()
                dbg.cornerRadius = dp(10).toFloat()
                dbg.setColor(if (m.mine) WA_BUBBLE_ME else WA_BUBBLE_PEER)
                dtv.background = dbg
                dwrap.gravity = if (m.mine) Gravity.END else Gravity.START
                dwrap.addView(dtv, LinearLayout.LayoutParams(-2, -2))
                return dwrap
            }
            // v0.3.5: pesan media punya bubble sendiri (foto/tile).
            if (m != null && m.mediaKind.isNotEmpty()) return mediaBubble(m)
            val wrap = LinearLayout(this@MainActivity)
            wrap.orientation = LinearLayout.HORIZONTAL
            wrap.setPadding(dp(8), dp(3), dp(8), dp(3))
            val bubble = TextView(this@MainActivity)
            bubble.textSize = 15f
            bubble.setTextColor(WA_TEXT)
            bubble.setPadding(dp(12), dp(8), dp(12), dp(8))
            bubble.maxWidth = (resources.displayMetrics.widthPixels * 0.78).toInt()
            val bg = GradientDrawable()
            bg.cornerRadius = dp(10).toFloat()
            // isi bubble: pesan + centang ala WA + jam kecil redup,
            // semuanya di ujung kanan bawah teks bubble. Centang cuma
            // buat pesan SENDIRI dan digerakkan chat-ack server:
            // 🕐 antrean aplikasi → ✓ server mengantrekan → ✓✓ sampai
            // ke socket peer → ✓✓ biru dibaca; ⚠️ Gagal = ketuk ulang.
            val body = m?.body ?: ""
            val tickStr = if (m?.mine == true) when (m.status) {
                0 -> " 🕐"
                1 -> " ✓"
                2 -> " ✓✓"
                4 -> " ✓✓"
                else -> " ⚠️ Gagal"
            } else ""
            // v0.3.7: penanda "diedit" kecil redup sebelum jam —
            // ikut gaya rentang ekor (kecil + redup) di bawah.
            val editedStr = if (m?.edited == true) "  diedit" else ""
            val timeStr = "  " + fmtTime(m?.ts ?: 0)
            val span = android.text.SpannableString(body + tickStr + editedStr + timeStr)
            if (tickStr.isNotEmpty()) {
                val tickColor = when (m?.status) {
                    4 -> Color.rgb(83, 189, 235)   // biru WA "sudah dibaca" — sama di dua tema
                    3 -> TH_ERR_TICK               // merah gagal
                    else -> TH_TICK
                }
                span.setSpan(android.text.style.ForegroundColorSpan(tickColor),
                    body.length, body.length + tickStr.length, 0)
                span.setSpan(android.text.style.RelativeSizeSpan(0.78f),
                    body.length, body.length + tickStr.length, 0)
            }
            val timeStart = body.length + tickStr.length
            span.setSpan(android.text.style.RelativeSizeSpan(0.7f), timeStart, span.length, 0)
            span.setSpan(android.text.style.ForegroundColorSpan(TH_TICK), timeStart, span.length, 0)
            bubble.text = span
            if (m?.mine == true) {
                bg.setColor(WA_BUBBLE_ME)
                wrap.gravity = Gravity.END
            } else {
                bg.setColor(WA_BUBBLE_PEER)
                wrap.gravity = Gravity.START
            }
            bubble.background = bg
            wrap.addView(bubble, LinearLayout.LayoutParams(-2, -2))
            return wrap
        }
    }

    // ---------- media: bubble, unduh, galeri (v0.3.5) ----------
    private fun mediaExt(m: Msg): String {
        val fromName = m.mediaName.substringAfterLast('.', "").lowercase()
        if (fromName.isNotEmpty() && fromName.length <= 5 && !fromName.contains('/')) return "." + fromName
        return when (m.mediaMime) {
            "image/jpeg" -> ".jpg"; "image/png" -> ".png"; "image/webp" -> ".webp"; "image/gif" -> ".gif"
            "video/mp4" -> ".mp4"; "video/webm" -> ".webm"; "video/quicktime" -> ".mov"
            else -> ".bin"
        }
    }

    private fun mediaCacheFile(m: Msg): File {
        val dir = File(cacheDir, "media"); if (!dir.exists()) dir.mkdirs()
        return File(dir, m.mediaId + mediaExt(m))
    }

    private val mediaWaiters = mutableMapOf<String, MutableList<(File?) -> Unit>>()

    // Pastikan berkas media ada di cache lokal; unduh dari server
    // (header Authorization — jalur APK) kalau belum. Selesai unduh,
    // foto/video disalin ke GALERI HP (saveToGallery) — file umum
    // TIDAK, dia baru ke Download pas diketuk user.
    private fun ensureMediaFile(m: Msg, onReady: (File?) -> Unit) {
        val f = mediaCacheFile(m)
        if (f.exists() && f.length() > 0) { onReady(f); return }
        if (m.mediaId.isEmpty()) { onReady(null); return }
        val start: Boolean
        synchronized(mediaWaiters) {
            val list = mediaWaiters.getOrPut(m.mediaId) { mutableListOf() }
            list.add(onReady)
            start = list.size == 1
        }
        if (!start) return
        thread {
            var ok: File? = null
            try {
                val tmp = File(f.parentFile, m.mediaId + ".part")
                val conn = URL(serverBase.trimEnd('/') + "/api/file/" + m.mediaId)
                    .openConnection() as HttpURLConnection
                conn.setRequestProperty("Authorization", "Bearer " + (prefs.getString("token", "") ?: ""))
                conn.connectTimeout = 15000; conn.readTimeout = 60000
                if (conn.responseCode == 200) {
                    conn.inputStream.use { inp -> tmp.outputStream().use { out -> inp.copyTo(out) } }
                    if (tmp.renameTo(f)) ok = f
                } else {
                    D2Log.add("CHAT", "unduh media " + m.mediaId + " → HTTP " + conn.responseCode)
                }
            } catch (e: Exception) {
                D2Log.add("CHAT", "unduh media " + m.mediaId + " gagal: " + (e.message ?: "?"))
            }
            if (ok != null && (m.mediaKind == "image" || m.mediaKind == "video")) saveToGallery(ok, m)
            val waiters: List<(File?) -> Unit>
            synchronized(mediaWaiters) { waiters = mediaWaiters.remove(m.mediaId) ?: emptyList() }
            runOnUiThread {
                waiters.forEach { it(ok) }
                if (ok != null) msgAdapter.notifyDataSetChanged()
            }
        }
    }

    // Foto/video masuk GALERI lewat MediaStore — album "d2cat" di
    // Pictures (foto) / Movies (video). Sesuai permintaan user:
    // media TIDAK disatukan dengan file umum di folder Download.
    private fun saveToGallery(f: File, m: Msg) {
        if (Build.VERSION.SDK_INT < 29) return
        val key = "gal_" + m.mediaId
        if (prefs.getBoolean(key, false)) return
        try {
            val isImg = m.mediaKind == "image"
            val coll = if (isImg) MediaStore.Images.Media.EXTERNAL_CONTENT_URI
                       else MediaStore.Video.Media.EXTERNAL_CONTENT_URI
            val values = ContentValues().apply {
                put(MediaStore.MediaColumns.DISPLAY_NAME,
                    m.mediaName.ifEmpty { "d2cat-" + m.mediaId + mediaExt(m) })
                put(MediaStore.MediaColumns.MIME_TYPE,
                    m.mediaMime.ifEmpty { if (isImg) "image/jpeg" else "video/mp4" })
                put(MediaStore.MediaColumns.RELATIVE_PATH, if (isImg) "Pictures/d2cat" else "Movies/d2cat")
                put(MediaStore.MediaColumns.IS_PENDING, 1)
            }
            val uri = contentResolver.insert(coll, values) ?: return
            contentResolver.openOutputStream(uri)?.use { out -> f.inputStream().use { it.copyTo(out) } }
            val done = ContentValues().apply { put(MediaStore.MediaColumns.IS_PENDING, 0) }
            contentResolver.update(uri, done, null, null)
            prefs.edit().putBoolean(key, true)
                .putString("galuri_" + m.mediaId, uri.toString()).apply()
            D2Log.add("CHAT", "media " + m.mediaId + " tersimpan ke galeri (" +
                (if (isImg) "Pictures/d2cat" else "Movies/d2cat") + ")")
        } catch (e: Exception) {
            D2Log.add("CHAT", "simpan ke galeri gagal: " + (e.message ?: "?"))
        }
    }

    // File umum (kind "file") → folder Download HP (MediaStore
    // Downloads), dipanggil pas user mengetuk bubble file.
    private fun saveToDownloads(f: File, m: Msg): Uri? {
        if (Build.VERSION.SDK_INT >= 29) {
            try {
                val values = ContentValues().apply {
                    put(MediaStore.MediaColumns.DISPLAY_NAME, m.mediaName.ifEmpty { "d2cat-file" })
                    put(MediaStore.MediaColumns.MIME_TYPE, m.mediaMime.ifEmpty { "application/octet-stream" })
                    put(MediaStore.MediaColumns.RELATIVE_PATH, Environment.DIRECTORY_DOWNLOADS)
                }
                val uri = contentResolver.insert(MediaStore.Downloads.EXTERNAL_CONTENT_URI, values) ?: return null
                contentResolver.openOutputStream(uri)?.use { out -> f.inputStream().use { it.copyTo(out) } }
                return uri
            } catch (e: Exception) { /* jatuh ke cara lama di bawah */ }
        }
        return try {
            val dir = Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOWNLOADS)
            val out = File(dir, m.mediaName.ifEmpty { "d2cat-file" })
            f.copyTo(out, overwrite = true)
            Uri.fromFile(out)
        } catch (e: Exception) { null }
    }

    private fun decodeSampled(path: String, target: Int): android.graphics.Bitmap? {
        val opts = android.graphics.BitmapFactory.Options()
        opts.inJustDecodeBounds = true
        android.graphics.BitmapFactory.decodeFile(path, opts)
        if (opts.outWidth <= 0) return null
        var sample = 1
        while (opts.outWidth / sample > target * 2 || opts.outHeight / sample > target * 2) sample *= 2
        opts.inSampleSize = sample
        opts.inJustDecodeBounds = false
        return android.graphics.BitmapFactory.decodeFile(path, opts)
    }

    private fun loadThumb(iv: ImageView, m: Msg) {
        val f = mediaCacheFile(m)
        if (f.exists() && f.length() > 0) {
            thread {
                val bmp = decodeSampled(f.path, 420)
                if (bmp != null) runOnUiThread { iv.setImageBitmap(bmp) }
            }
            return
        }
        ensureMediaFile(m) { file ->
            if (file != null) {
                val bmp = decodeSampled(file.path, 420)
                if (bmp != null) iv.setImageBitmap(bmp)
            }
        }
    }

    // Bubble media: foto dirender langsung, video/file jadi tile.
    // Baris status di bawahnya pola yang sama dengan bubble teks
    // (centang dari chat-ack + jam), plus progres upload buat
    // pesan sendiri yang file-nya masih naik ke server.
    private fun mediaBubble(m: Msg): View {
        val wrap = LinearLayout(this)
        wrap.orientation = LinearLayout.HORIZONTAL
        wrap.setPadding(dp(8), dp(3), dp(8), dp(3))
        val col = LinearLayout(this)
        col.orientation = LinearLayout.VERTICAL
        col.setPadding(dp(8), dp(8), dp(8), dp(6))
        val bg = GradientDrawable(); bg.cornerRadius = dp(10).toFloat()
        bg.setColor(if (m.mine) WA_BUBBLE_ME else WA_BUBBLE_PEER)
        col.background = bg
        val maxW = (resources.displayMetrics.widthPixels * 0.72).toInt()
        when (m.mediaKind) {
            "image" -> {
                val iv = ImageView(this)
                iv.layoutParams = LinearLayout.LayoutParams(dp(210), dp(210))
                iv.scaleType = ImageView.ScaleType.CENTER_CROP
                iv.setBackgroundColor(TH_TILE)
                col.addView(iv)
                if (m.mediaId.isNotEmpty()) loadThumb(iv, m)
                else if (m.localUri.isNotEmpty()) {
                    try { iv.setImageURI(Uri.parse(m.localUri)) } catch (e: Exception) { /* abaikan */ }
                }
            }
            "video" -> {
                val t = TextView(this)
                t.text = "🎬 Video\n" + fmtSize(m.mediaSize)
                t.textSize = 15f; t.setTextColor(WA_TEXT)
                t.setPadding(dp(6), dp(10), dp(6), dp(10))
                t.layoutParams = LinearLayout.LayoutParams(maxW, -2)
                col.addView(t)
            }
            else -> {
                val t = TextView(this)
                t.text = "📄 " + m.mediaName.ifEmpty { "File" } + "\n" + fmtSize(m.mediaSize)
                t.textSize = 15f; t.setTextColor(WA_TEXT)
                t.setPadding(dp(6), dp(10), dp(6), dp(10))
                t.layoutParams = LinearLayout.LayoutParams(maxW, -2)
                col.addView(t)
            }
        }
        if (m.mine && m.uploadPct in 0..99) {
            val p = TextView(this)
            p.text = "🕐 Mengupload " + m.uploadPct + "%"
            p.textSize = 12f; p.setTextColor(WA_MUTED)
            p.setPadding(dp(2), dp(4), 0, 0)
            col.addView(p)
        }
        // v0.3.6: keterangan (caption) = baris teks SENDIRI di bawah
        // media, di atas baris centang/jam — pola WA.
        if (m.body.isNotEmpty()) {
            val capt = TextView(this)
            capt.text = m.body
            capt.textSize = 14f; capt.setTextColor(WA_TEXT)
            capt.setPadding(dp(2), dp(6), dp(2), 0)
            capt.layoutParams = LinearLayout.LayoutParams(maxW, -2)
            col.addView(capt)
        }
        val tickStr = if (m.mine) when (m.status) {
            0 -> "🕐"; 1 -> "✓"; 2 -> "✓✓"; 4 -> "✓✓"; else -> "⚠️ Gagal"
        } else ""
        val cap = TextView(this)
        // v0.3.7: keterangan yang diedit → penanda "diedit" di awal
        // baris centang/jam.
        cap.text = (if (m.edited) "diedit  " else "") +
            (if (tickStr.isNotEmpty()) tickStr + "  " else "") + fmtTime(m.ts)
        cap.textSize = 11f
        cap.setTextColor(if (m.mine && m.status == 4) Color.rgb(83, 189, 235) else WA_MUTED)
        cap.gravity = Gravity.END
        cap.setPadding(0, dp(4), 0, 0)
        col.addView(cap)
        wrap.gravity = if (m.mine) Gravity.END else Gravity.START
        wrap.addView(col, LinearLayout.LayoutParams(-2, -2))
        return wrap
    }

    // Ketuk bubble media: foto/video dibuka di penampil internal
    // (salinan galeri kalau sudah tersimpan), file umum diunduh ke
    // folder Download lalu ditawari penampil sistem.
    private fun openMedia(m: Msg) {
        if (m.mediaKind == "file") {
            toast("Mengunduh " + m.mediaName.ifEmpty { "file" } + "…")
            ensureMediaFile(m) { f ->
                if (f == null) { toast("Unduh gagal"); return@ensureMediaFile }
                val uri = saveToDownloads(f, m)
                toast("Tersimpan di folder Download: " + m.mediaName.ifEmpty { "file" })
                if (isApkFile(m)) {
                    // v0.3.17: APK hasil terima file 📎 → jalur
                    // PASANG (izin sumber tidak dikenal + prompt
                    // pemasang sistem), bukan penampil umum.
                    maybeInstallApk(f)
                    return@ensureMediaFile
                }
                if (uri != null) {
                    try {
                        val it = Intent(Intent.ACTION_VIEW)
                        it.setDataAndType(uri, m.mediaMime.ifEmpty { "*/*" })
                        it.addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
                        startActivity(it)
                    } catch (e: Exception) { /* tidak ada penampil — file tetap tersimpan */ }
                }
            }
            return
        }
        ensureMediaFile(m) { f ->
            val galUri = prefs.getString("galuri_" + m.mediaId, null)
            if (m.mediaKind == "image") {
                mediaVideo.visibility = View.GONE
                mediaImg.visibility = View.VISIBLE
                if (galUri != null) mediaImg.setImageURI(Uri.parse(galUri))
                else if (f != null) {
                    val bmp = decodeSampled(f.path, 1200)
                    if (bmp != null) mediaImg.setImageBitmap(bmp)
                }
                mediaScr.visibility = View.VISIBLE
            } else if (m.mediaKind == "video") {
                mediaImg.visibility = View.GONE
                mediaVideo.visibility = View.VISIBLE
                if (galUri != null) mediaVideo.setVideoURI(Uri.parse(galUri))
                else if (f != null) mediaVideo.setVideoPath(f.path)
                mediaScr.visibility = View.VISIBLE
                mediaVideo.start()
            }
        }
    }

    // ===== v0.3.17: pasang APK dari dalam d2cat =====
    // User memakai d2cat buat KIRIM APK (alur file 📎) — APK yang
    // DITERIMA sekarang bisa dipasang tanpa keluar ke file manager.
    // Deteksi APK: dari nama berkas (.apk) atau mime paket Android.
    private fun isApkFile(m: Msg): Boolean =
        m.mediaName.lowercase().endsWith(".apk") ||
            m.mediaMime == "application/vnd.android.package-archive"

    // APK yang menunggu izin "pasang aplikasi tidak dikenal": user
    // dikirim ke Pengaturan dulu; pas balik (onResume) dan izinnya
    // sudah aktif, prompt pasang dibuka otomatis.
    private var pendingInstallFile: File? = null
    private var pendingInstallAwait: Boolean = false

    private fun maybeInstallApk(f: File) {
        if (!packageManager.canRequestPackageInstalls()) {
            pendingInstallFile = f
            pendingInstallAwait = true
            toast("Izinkan d2cat memasang APK ya — aktifkan izinnya di Pengaturan, lalu kembali ke sini")
            try {
                startActivity(
                    Intent(
                        Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES,
                        Uri.parse("package:" + packageName)
                    )
                )
            } catch (e: Exception) {
                pendingInstallFile = null
                pendingInstallAwait = false
                D2Log.add("CHAT", "buka Pengaturan izin pasang APK GAGAL: " + (e.message ?: e.javaClass.simpleName))
                toast("Tidak bisa membuka Pengaturan izin pasang APK")
            }
            return
        }
        fireInstallIntent(f)
    }

    // Prompt pemasang sistem buat berkas APK lokal: ACTION_VIEW +
    // mime paket Android atas content:// URI dari D2FileProvider
    // (salinan unduhan di cache media — berkas yang sama yang juga
    // disalin ke folder Download buat user).
    private fun fireInstallIntent(f: File) {
        try {
            val uri = D2FileProvider.uriForFile(this, f)
            if (uri == null) {
                D2Log.add("CHAT", "pasang APK GAGAL: berkas di luar root provider: " + f.path)
                toast("Berkas APK tidak bisa dibagikan ke pemasang")
                return
            }
            val it = Intent(Intent.ACTION_VIEW)
            it.setDataAndType(uri, "application/vnd.android.package-archive")
            it.addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_ACTIVITY_NEW_TASK)
            startActivity(it)
            D2Log.add("CHAT", "prompt pasang APK dibuka: " + f.name)
        } catch (e: Exception) {
            D2Log.add("CHAT", "buka pemasang APK GAGAL: " + (e.message ?: e.javaClass.simpleName))
            toast("Tidak bisa membuka pemasang APK")
        }
    }

    private fun closeMedia() {
        try { mediaVideo.stopPlayback() } catch (e: Exception) { /* abaikan */ }
        mediaScr.visibility = View.GONE
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        prefs = getSharedPreferences("d2cat", MODE_PRIVATE)
        serverBase = prefs.getString("server", DEFAULT_SERVER) ?: DEFAULT_SERVER
        // v0.3.14: tema tersimpan — dibaca SEBELUM buildUi; default
        // gelap (tampilan lama) kalau belum pernah dipilih.
        darkTheme = prefs.getBoolean("themeDark", true)
        D2Log.init(this)
        // v0.3.10: versi dibaca dari PackageInfo — header Log lama
        // MENULIS "v0.3.8" secara hardcoded dan tetap begitu pas
        // v0.3.9 jalan (Log HP 2026-12-09), bikin screenshot Log
        // berbohong soal versi yang sedang dites.
        val vn = try { packageManager.getPackageInfo(packageName, 0).versionName } catch (e: Exception) { null } ?: "?"
        D2Log.add("APP", "=== d2cat v" + vn + " mulai (MainActivity onCreate) ===")
        D2Log.onNewLine = {
            if (::logScr.isInitialized && logScr.visibility == View.VISIBLE) {
                runOnUiThread { refreshLogView() }
            }
        }
        loadConvs()
        // v0.3.19: nama tampilan + buku telepon ikut dimuat dari
        // prefs; nama saya dari cache lokal (auth-ok memperbarui).
        loadPeerNames()
        loadContacts()
        myDisplayName = prefs.getString("myname", null)?.takeIf { it.isNotEmpty() }
        // Pasang sink UI ke service: semua pesan server mampir ke handleMsg.
        ChatService.uiSink = { text ->
            val m = try { JSONObject(text) } catch (e: Exception) { null }
            if (m != null) runOnUiThread { handleMsg(m) }
        }
        ChatService.uiStateSink = { reason ->
            runOnUiThread {
                authed = false; connecting = false
                connStatus.text = reason
            }
        }
        // Service melaporkan frame chat yang BARU SAJA tertulis ke
        // socket (kirim langsung maupun flush antrean) — timer ack
        // 15 dtk mulai dari momen INI, bukan dari momen enqueue
        // (v0.3.2 menandai ⚠️ pesan yang bahkan belum pernah keluar
        // dari HP karena timernya jalan selama frame masih mengantre).
        ChatService.uiWriteSink = { id ->
            runOnUiThread { onChatWritten(id) }
        }
        buildUi()
        // Izin notifikasi (Android 13+): tanpa ini, dering panggilan
        // masuk di background (notifikasi full-screen) tidak tampil.
        if (Build.VERSION.SDK_INT >= 33 &&
            checkSelfPermission(android.Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED) {
            try { requestPermissions(arrayOf(android.Manifest.permission.POST_NOTIFICATIONS), 78) }
            catch (e: Exception) { /* abaikan */ }
        }
        val token = prefs.getString("token", null)
        if (!token.isNullOrEmpty()) {
            connStatus.text = "Menghubungkan dengan sesi tersimpan..."
            pendingAuth = JSONObject().put("type", "auth").put("token", token)
            startConnection()
        }
        handleIncomingIntent(intent)
        handleOpenConvIntent(intent)
    }

    override fun onNewIntent(intent: Intent?) {
        super.onNewIntent(intent)
        if (intent != null) {
            handleIncomingIntent(intent)
            handleOpenConvIntent(intent)
        }
    }

    // v0.3.13: ketukan notifikasi pesan membawa extra open_conv —
    // buka percakapan ITU. Belum authed (mulai dingin dari
    // notifikasi, token lagi dipulihkan) → titipkan dulu, dibuka
    // begitu auth-ok sampai (handler auth-ok + syncFromService
    // memanggil processPendingOpenConv).
    private var pendingOpenConv: String? = null
    private fun handleOpenConvIntent(intent: Intent) {
        val peer = intent.getStringExtra("open_conv") ?: return
        D2Log.add("CHAT", "intent open_conv dari notifikasi: @" + peer)
        pendingOpenConv = peer
        processPendingOpenConv()
    }
    private fun processPendingOpenConv() {
        val peer = pendingOpenConv ?: return
        if (!authed) return
        pendingOpenConv = null
        openChat(peer)
    }

    // Service membangunkan activity ini pas ada panggilan masuk di
    // background — extras-nya diubah jadi layar panggilan masuk.
    private fun handleIncomingIntent(intent: Intent) {
        val from = intent.getStringExtra("inc_from") ?: return
        D2Log.add("CALL", "activity dibangunkan intent panggilan masuk dari @" + from +
            " mode=" + (intent.getStringExtra("inc_mode") ?: "voice"))
        if (callOverlay.visibility == View.VISIBLE) return
        if (incomingScr.visibility == View.VISIBLE) return
        incomingFrom = from
        incomingMode = intent.getStringExtra("inc_mode") ?: "voice"
        incomingOfferJson = intent.getStringExtra("inc_offer")
        showIncoming(from, incomingMode)
    }

    // true = frame terkirim sekarang ATAU diterima antrean service
    // buat di-flush pas tersambung lagi. false = tidak ada sesi.
    private fun sendWs(text: String): Boolean = ChatService.instance?.send(text) ?: false

    private fun buildUi() {
        root = FrameLayout(this)
        root.setBackgroundColor(WA_BG)

        // ----- layar connect -----
        connectScr = LinearLayout(this); connectScr.orientation = LinearLayout.VERTICAL
        connectScr.setBackgroundColor(WA_BG)
        connectScr.setPadding(dp(18), dp(18), dp(18), dp(18))
        // v0.3.14: judul + tombol tema (☀️/🌙) di kanan atas —
        // tema bisa diganti bahkan sebelum login.
        val connHeadRow = LinearLayout(this); connHeadRow.orientation = LinearLayout.HORIZONTAL
        connHeadRow.gravity = Gravity.CENTER_VERTICAL
        connHeadRow.addView(mkTitle("🐱 d2cat", 26f), LinearLayout.LayoutParams(0, -2, 1f))
        val bTheme0 = TextView(this)
        bTheme0.text = if (darkTheme) "☀️" else "🌙"; bTheme0.textSize = 20f
        bTheme0.setPadding(dp(10), dp(6), dp(2), dp(6))
        bTheme0.setOnClickListener { toggleTheme() }
        connHeadRow.addView(bTheme0, LinearLayout.LayoutParams(-2, -2))
        connectScr.addView(connHeadRow)
        val subTitle = mkTitle("Chat + telpon/video, server Worker", 13f)
        subTitle.setTextColor(WA_MUTED)
        connectScr.addView(subTitle)
        fServer = mkEdit("Server (https://...)"); fServer.setText(serverBase)
        connectScr.addView(fServer, colLp())
        // v0.3.19: layar connect sekarang LOGIN saja (pendaftaran
        // pindah ke alur bertahap ala WA — lihat welcomeScr/regScr).
        // Label kolomnya jujur: server menerima username ATAU email.
        loginForm = LinearLayout(this); loginForm.orientation = LinearLayout.VERTICAL
        fLoginId = mkEdit("Username atau email"); fLoginPw = mkEdit("password", true)
        loginForm.addView(fLoginId, colLp()); loginForm.addView(fLoginPw, colLp())
        val bLogin = mkBtn("Login")
        loginForm.addView(bLogin, colLp())
        connectScr.addView(loginForm)
        val bToReg = TextView(this)
        bToReg.text = "Belum punya akun? Daftar"
        bToReg.textSize = 15f; bToReg.setTextColor(WA_ACCENT)
        bToReg.gravity = Gravity.CENTER
        bToReg.setPadding(0, dp(14), 0, dp(4))
        bToReg.setOnClickListener { showRegStep(1) }
        connectScr.addView(bToReg)

        connStatus = mkTitle("Belum terhubung.", 13f)
        connStatus.setTextColor(WA_MUTED)
        connectScr.addView(connStatus)
        // Cat pertama buat user baru = layar sambutan (welcomeScr);
        // layar ini baru tampil lewat "Masuk" / auth gagal / logout.
        connectScr.visibility = View.GONE
        root.addView(connectScr)

        bLogin.setOnClickListener {
            serverBase = fServer.text.toString().trim().trimEnd('/').ifEmpty { DEFAULT_SERVER }
            pendingAuth = JSONObject().put("type", "login")
                .put("id", fLoginId.text.toString().trim())
                .put("password", fLoginPw.text.toString())
            fromRegistration = false
            loggedOut = false; connStatus.text = "Menghubungkan..."; startConnection()
        }

        // ----- v0.3.19: layar sambutan (pintu masuk user baru) -----
        welcomeScr = LinearLayout(this); welcomeScr.orientation = LinearLayout.VERTICAL
        welcomeScr.setBackgroundColor(WA_BG)
        welcomeScr.setPadding(dp(24), dp(36), dp(24), dp(24))
        welcomeScr.gravity = Gravity.CENTER_HORIZONTAL
        val wLogo = TextView(this)
        wLogo.text = "🐱"; wLogo.textSize = 72f; wLogo.gravity = Gravity.CENTER
        welcomeScr.addView(wLogo)
        val wTitle = mkTitle("Selamat datang di d2cat", 24f)
        wTitle.setTypeface(null, android.graphics.Typeface.BOLD)
        wTitle.gravity = Gravity.CENTER
        welcomeScr.addView(wTitle)
        val wSub = mkTitle("Chat + telpon/video sama sesama pengguna d2cat. Daftar sebentar, satu langkah sekali jalan.", 14f)
        wSub.setTextColor(WA_MUTED); wSub.gravity = Gravity.CENTER
        welcomeScr.addView(wSub)
        val fServerW = mkEdit("Server (https://...)"); fServerW.setText(serverBase)
        welcomeScr.addView(fServerW, colLp())
        val bWelcomeNext = mkBtn("Lanjut")
        welcomeScr.addView(bWelcomeNext, colLp())
        val bToLogin = TextView(this)
        bToLogin.text = "Sudah punya akun? Masuk"
        bToLogin.textSize = 15f; bToLogin.setTextColor(WA_ACCENT)
        bToLogin.gravity = Gravity.CENTER
        bToLogin.setPadding(0, dp(14), 0, dp(4))
        welcomeScr.addView(bToLogin)
        root.addView(welcomeScr)
        bWelcomeNext.setOnClickListener {
            serverBase = fServerW.text.toString().trim().trimEnd('/').ifEmpty { DEFAULT_SERVER }
            showRegStep(1)
        }
        bToLogin.setOnClickListener {
            serverBase = fServerW.text.toString().trim().trimEnd('/').ifEmpty { DEFAULT_SERVER }
            fServer.setText(serverBase)
            showOnly(connectScr)
        }

        // ----- v0.3.19: layar daftar BERTAHAP ala WA -----
        // Satu langkah satu kolom: (1) nama lengkap, (2) username
        // (dicek live ketersediaannya — dia alamat kontak/telpon),
        // (3) email, (4) password.
        regScr = LinearLayout(this); regScr.orientation = LinearLayout.VERTICAL
        regScr.setBackgroundColor(WA_BG)
        regScr.setPadding(dp(18), dp(18), dp(18), dp(18))
        regScr.visibility = View.GONE
        val regHead = LinearLayout(this); regHead.orientation = LinearLayout.HORIZONTAL
        regHead.gravity = Gravity.CENTER_VERTICAL
        val bRegBackTop = TextView(this)
        bRegBackTop.text = "←"; bRegBackTop.textSize = 22f; bRegBackTop.setTextColor(WA_TEXT)
        bRegBackTop.setPadding(dp(2), dp(4), dp(12), dp(4))
        bRegBackTop.setOnClickListener { regBack() }
        regHead.addView(bRegBackTop)
        val regTitle = mkTitle("Daftar", 20f)
        regTitle.setTypeface(null, android.graphics.Typeface.BOLD)
        regHead.addView(regTitle, LinearLayout.LayoutParams(0, -2, 1f))
        regStepLbl = mkTitle("Langkah 1 dari 4", 13f)
        regStepLbl.setTextColor(WA_MUTED)
        regHead.addView(regStepLbl)
        regScr.addView(regHead)
        regStepTitle = mkTitle("Nama lengkap kamu", 18f)
        regStepTitle.setTypeface(null, android.graphics.Typeface.BOLD)
        regScr.addView(regStepTitle)
        regStepHint = mkTitle("", 13f)
        regStepHint.setTextColor(WA_MUTED)
        regScr.addView(regStepHint)
        fRegStep = mkEdit("nama lengkap")
        regScr.addView(fRegStep, colLp())
        regUserStatus = mkTitle("", 13f)
        regScr.addView(regUserStatus)
        val regBtnRow = LinearLayout(this); regBtnRow.orientation = LinearLayout.HORIZONTAL
        bRegNext = mkBtn("Lanjut")
        val bRegBack = mkBtn("Kembali", TH_INACTIVE)
        regBtnRow.addView(bRegBack, LinearLayout.LayoutParams(0, -2, 1f))
        regBtnRow.addView(bRegNext, LinearLayout.LayoutParams(0, -2, 1f))
        regScr.addView(regBtnRow, colLp())
        regStatus = mkTitle("", 13f)
        regStatus.setTextColor(WA_MUTED)
        regScr.addView(regStatus)
        root.addView(regScr)
        bRegBack.setOnClickListener { regBack() }
        bRegNext.setOnClickListener { regNext() }
        fRegStep.addTextChangedListener(object : android.text.TextWatcher {
            override fun afterTextChanged(s: android.text.Editable?) {
                if (regStep == 2) scheduleUsernameCheck()
            }
            override fun beforeTextChanged(s: CharSequence?, a: Int, b: Int, c: Int) {}
            override fun onTextChanged(s: CharSequence?, a: Int, b: Int, c: Int) {}
        })

        // ----- layar boot / pulihkan sesi (v0.3.18) -----
        // Layar netral yang tampil SELAMA sesi tersimpan dipulihkan
        // pas mulai dingin. Dulu layar pertama yang dicat selalu
        // connectScr (form login) karena dia satu-satunya layar
        // yang tidak GONE — form login "nongol dulu terus ngilang"
        // tiap buka aplikasi walau token sehat. Sekarang: token
        // ada → bootScr yang jadi cat pertama (lihat akhir
        // buildUi), form login cuma lahir kalau memang tidak ada
        // sesi atau auth beneran gagal (handler auth-error).
        bootScr = LinearLayout(this); bootScr.orientation = LinearLayout.VERTICAL
        bootScr.setBackgroundColor(WA_BG)
        bootScr.gravity = Gravity.CENTER
        bootScr.visibility = View.GONE
        val bootLogo = mkTitle("🐱 d2cat", 30f)
        bootLogo.gravity = Gravity.CENTER
        bootScr.addView(bootLogo)
        val bootSpin = android.widget.ProgressBar(this)
        try {
            bootSpin.indeterminateTintList =
                android.content.res.ColorStateList.valueOf(WA_ACCENT)
        } catch (e: Exception) { /* abaikan */ }
        val bootSpinLp = LinearLayout.LayoutParams(-2, -2); bootSpinLp.topMargin = dp(16)
        bootScr.addView(bootSpin, bootSpinLp)
        val bootLbl = mkTitle("Memulihkan sesi...", 14f)
        bootLbl.setTextColor(WA_MUTED)
        bootLbl.gravity = Gravity.CENTER
        val bootLblLp = LinearLayout.LayoutParams(-2, -2); bootLblLp.topMargin = dp(10)
        bootScr.addView(bootLbl, bootLblLp)
        root.addView(bootScr)

        // ----- layar utama (home): tab CHAT / ONLINE ala WA -----
        homeScr = LinearLayout(this); homeScr.orientation = LinearLayout.VERTICAL
        homeScr.setBackgroundColor(WA_BG)
        homeScr.visibility = View.GONE
        // Header ala WA: bar #1f2c34 berisi judul + tab berunderline aksen
        val headerBar = LinearLayout(this); headerBar.orientation = LinearLayout.VERTICAL
        headerBar.setBackgroundColor(WA_HEAD)
        val homeHead = LinearLayout(this); homeHead.orientation = LinearLayout.HORIZONTAL
        homeHead.gravity = Gravity.CENTER_VERTICAL
        homeHead.setPadding(dp(14), dp(10), dp(14), dp(4))
        homeTitle = mkTitle("🐱 d2cat", 20f)
        homeTitle.setTypeface(null, android.graphics.Typeface.BOLD)
        val bLog = TextView(this)
        bLog.text = "Log"; bLog.textSize = 14f; bLog.setTextColor(WA_MUTED)
        bLog.setPadding(dp(10), dp(6), dp(8), dp(6))
        val bLogout = TextView(this)
        bLogout.text = "Logout"; bLogout.textSize = 14f; bLogout.setTextColor(WA_MUTED)
        bLogout.setPadding(dp(10), dp(6), dp(4), dp(6))
        // v0.3.14: tombol tema di header daftar chat (permintaan
        // user: "adain tema gelap dan terang") — ikon menunjukkan
        // tema TUJUAN: ☀️ pas gelap, 🌙 pas terang.
        val bTheme = TextView(this)
        bTheme.text = if (darkTheme) "☀️" else "🌙"; bTheme.textSize = 16f
        bTheme.setPadding(dp(10), dp(6), dp(8), dp(6))
        bTheme.setOnClickListener { toggleTheme() }
        homeHead.addView(homeTitle, LinearLayout.LayoutParams(0, -2, 1f))
        homeHead.addView(bLog, LinearLayout.LayoutParams(-2, -2))
        homeHead.addView(bTheme, LinearLayout.LayoutParams(-2, -2))
        homeHead.addView(bLogout, LinearLayout.LayoutParams(-2, -2))
        bLog.setOnClickListener { showLog() }
        headerBar.addView(homeHead)
        val tabRow2 = LinearLayout(this); tabRow2.orientation = LinearLayout.HORIZONTAL
        fun mkTab(label: String): LinearLayout {
            val box = LinearLayout(this); box.orientation = LinearLayout.VERTICAL
            val lbl = TextView(this); lbl.text = label; lbl.textSize = 15f
            lbl.gravity = Gravity.CENTER
            lbl.setTypeface(null, android.graphics.Typeface.BOLD)
            lbl.setPadding(0, dp(10), 0, dp(8))
            val line = View(this); line.layoutParams = LinearLayout.LayoutParams(-1, dp(3))
            box.addView(lbl); box.addView(line)
            if (label == "CHAT") { tabChatsLbl = lbl; tabChatsLine = line }
            else { tabOnlineLbl = lbl; tabOnlineLine = line }
            return box
        }
        val tabChatsBox = mkTab("CHAT")
        val tabOnlineBox = mkTab("ONLINE")
        tabRow2.addView(tabChatsBox, LinearLayout.LayoutParams(0, -2, 1f))
        tabRow2.addView(tabOnlineBox, LinearLayout.LayoutParams(0, -2, 1f))
        headerBar.addView(tabRow2)
        homeScr.addView(headerBar)
        tabChatsBox.setOnClickListener { showHome(true) }
        tabOnlineBox.setOnClickListener { showHome(false) }
        bLogout.setOnClickListener { doLogout() }

        // panel Chat: kolom "chat baru" + daftar percakapan
        chatsPanel = LinearLayout(this); chatsPanel.orientation = LinearLayout.VERTICAL
        chatsPanel.setPadding(dp(14), dp(10), dp(14), dp(10))
        val newRow = LinearLayout(this); newRow.orientation = LinearLayout.HORIZONTAL
        fNewChat = mkEdit("Chat baru: ketik username / @username")
        val bNewChat = mkBtn("Mulai")
        newRow.addView(fNewChat, LinearLayout.LayoutParams(0, -2, 1f))
        newRow.addView(bNewChat, LinearLayout.LayoutParams(-2, -2))
        chatsPanel.addView(newRow, colLp())
        bNewChat.setOnClickListener { startNewChat() }
        // v0.3.19: baris aksi — Buku Telepon + Edit Profil.
        val actionRow = LinearLayout(this); actionRow.orientation = LinearLayout.HORIZONTAL
        actionRow.setPadding(0, dp(2), 0, dp(2))
        fun actionBtn(label: String): TextView {
            val t = TextView(this)
            t.text = label; t.textSize = 15f; t.setTextColor(WA_ACCENT)
            t.gravity = Gravity.CENTER
            t.setPadding(dp(8), dp(8), dp(8), dp(8))
            return t
        }
        val bContacts = actionBtn("📖 Buku Telepon")
        bContacts.setOnClickListener { showContacts() }
        val bProfile = actionBtn("👤 Profil")
        bProfile.setOnClickListener { showEditProfile() }
        actionRow.addView(bContacts, LinearLayout.LayoutParams(0, -2, 1f))
        actionRow.addView(bProfile, LinearLayout.LayoutParams(0, -2, 1f))
        chatsPanel.addView(actionRow, colLp())
        // v0.3.5: Paksa Relay (TCP) — disimpan di prefs,
        // diteruskan ke call.html lewat CallBridge.cfg() ("relay").
        // v0.3.7: tampilannya SAKLAR geser on/off (permintaan user:
        // "jangan centang, tapi tombol on/off aja, kiri kanan
        // berubah warna") — jalur abu pas OFF, hijau WA pas ON,
        // kenop putih pindah kiri/kanan. Pref-nya TIDAK berubah:
        // boolean "forceRelay" yang sama, nilai lama terbawa.
        val relayRow = LinearLayout(this); relayRow.orientation = LinearLayout.HORIZONTAL
        relayRow.gravity = Gravity.CENTER_VERTICAL
        relayRow.setPadding(0, dp(8), 0, dp(8))
        val relayLabel = TextView(this)
        relayLabel.text = "Paksa Relay (TCP) — buat jalur tanpa UDP"
        relayLabel.textSize = 15f; relayLabel.setTextColor(WA_TEXT)
        relayRow.addView(relayLabel, LinearLayout.LayoutParams(0, -2, 1f))
        val relayTrackBg = GradientDrawable()
        relayTrackBg.cornerRadius = dp(15).toFloat()
        val relayTrack = FrameLayout(this)
        relayTrack.background = relayTrackBg
        val relayKnobBg = GradientDrawable()
        relayKnobBg.shape = GradientDrawable.OVAL
        relayKnobBg.setColor(Color.WHITE)
        val relayKnob = View(this)
        relayKnob.background = relayKnobBg
        val relayKnobLp = FrameLayout.LayoutParams(dp(24), dp(24))
        relayKnobLp.marginStart = dp(3); relayKnobLp.marginEnd = dp(3); relayKnobLp.topMargin = dp(3)
        relayTrack.addView(relayKnob, relayKnobLp)
        relayRow.addView(relayTrack, LinearLayout.LayoutParams(dp(52), dp(30)))
        fun paintRelay() {
            val on = prefs.getBoolean("forceRelay", false)
            relayTrackBg.setColor(if (on) WA_ACCENT else TH_INACTIVE)
            relayKnobLp.gravity = if (on) Gravity.END else Gravity.START
            relayKnob.layoutParams = relayKnobLp
        }
        paintRelay()
        val toggleRelay = View.OnClickListener {
            val on = !prefs.getBoolean("forceRelay", false)
            prefs.edit().putBoolean("forceRelay", on).apply()
            paintRelay()
            D2Log.add("CALL", "saklar Paksa Relay (TCP) = " + on)
        }
        relayRow.setOnClickListener(toggleRelay)
        relayTrack.setOnClickListener(toggleRelay)
        chatsPanel.addView(relayRow, colLp())
        val chatsHint = mkTitle("Percakapan kamu:", 13f)
        chatsHint.setTextColor(WA_MUTED)
        chatsPanel.addView(chatsHint)
        chatsList = ListView(this); chatsList.adapter = convAdapter
        chatsList.setBackgroundColor(WA_BG); chatsList.divider = null
        chatsPanel.addView(chatsList, LinearLayout.LayoutParams(-1, 0, 1f))
        homeScr.addView(chatsPanel, LinearLayout.LayoutParams(-1, 0, 1f))
        chatsList.setOnItemClickListener { _, _, pos, _ ->
            val peer = convOrder.getOrNull(pos) ?: return@setOnItemClickListener
            openChat(peer)
        }

        // panel Online: dial nelpon + daftar yang lagi online
        onlinePanel = LinearLayout(this); onlinePanel.orientation = LinearLayout.VERTICAL
        onlinePanel.setPadding(dp(14), dp(10), dp(14), dp(10))
        onlinePanel.visibility = View.GONE
        usersTitle = mkTitle("Online", 20f)
        onlinePanel.addView(usersTitle)
        fDial = mkEdit("Ketik username / @username buat nelpon")
        onlinePanel.addView(fDial, colLp())
        val dialRow = LinearLayout(this); dialRow.orientation = LinearLayout.HORIZONTAL
        val bDialVoice = mkBtn("📞 Panggil")
        // v0.3.7: dulu 🎥 Video dikasih abu-abu (55,66,72) — user
        // protes "orang awam ngira mati tuh tombol". Sekarang sama
        // hijaunya dengan Panggil (default mkBtn = WA_ACCENT).
        val bDialVideo = mkBtn("🎥 Video")
        dialRow.addView(bDialVoice, LinearLayout.LayoutParams(0, -2, 1f))
        dialRow.addView(bDialVideo, LinearLayout.LayoutParams(0, -2, 1f))
        onlinePanel.addView(dialRow, colLp())
        bDialVoice.setOnClickListener { dialCall("voice") }
        bDialVideo.setOnClickListener { dialCall("video") }
        usersList = ListView(this); usersList.adapter = onlineAdapter
        usersList.setBackgroundColor(WA_BG); usersList.divider = null
        onlinePanel.addView(usersList, LinearLayout.LayoutParams(-1, 0, 1f))
        homeScr.addView(onlinePanel, LinearLayout.LayoutParams(-1, 0, 1f))
        root.addView(homeScr)
        usersList.setOnItemClickListener { _, _, pos, _ ->
            val name = onlineUsers.getOrNull(pos) ?: return@setOnItemClickListener
            openChat(name)
        }

        // ----- v0.3.19: layar Buku Telepon -----
        contactsScr = LinearLayout(this); contactsScr.orientation = LinearLayout.VERTICAL
        contactsScr.setBackgroundColor(WA_BG)
        contactsScr.visibility = View.GONE
        val ctHead = LinearLayout(this); ctHead.orientation = LinearLayout.HORIZONTAL
        ctHead.setBackgroundColor(WA_HEAD)
        ctHead.gravity = Gravity.CENTER_VERTICAL
        ctHead.setPadding(dp(6), dp(8), dp(10), dp(8))
        val bCtBack = TextView(this)
        bCtBack.text = "←"; bCtBack.textSize = 22f; bCtBack.setTextColor(WA_TEXT)
        bCtBack.setPadding(dp(8), dp(4), dp(10), dp(4))
        bCtBack.setOnClickListener { showHome(true) }
        ctHead.addView(bCtBack)
        val ctTitle = mkTitle("📖 Buku Telepon", 18f)
        ctTitle.setTypeface(null, android.graphics.Typeface.BOLD)
        ctHead.addView(ctTitle, LinearLayout.LayoutParams(0, -2, 1f))
        val bCtAdd = TextView(this)
        bCtAdd.text = "＋ Tambah"; bCtAdd.textSize = 15f; bCtAdd.setTextColor(WA_ACCENT)
        bCtAdd.setPadding(dp(8), dp(6), dp(4), dp(6))
        bCtAdd.setOnClickListener { promptAddContact() }
        ctHead.addView(bCtAdd)
        contactsScr.addView(ctHead)
        contactsList = ListView(this); contactsList.adapter = contactsAdapter
        contactsList.setBackgroundColor(WA_BG); contactsList.divider = null
        contactsScr.addView(contactsList, LinearLayout.LayoutParams(-1, 0, 1f))
        root.addView(contactsScr)
        contactsList.setOnItemClickListener { _, _, pos, _ ->
            val c = contacts.getOrNull(pos) ?: return@setOnItemClickListener
            openChat(c.username)
        }
        contactsList.setOnItemLongClickListener { _, _, pos, _ ->
            val c = contacts.getOrNull(pos) ?: return@setOnItemLongClickListener false
            showContactMenu(c)
            true
        }

        // ----- layar chat (gaya WA) -----
        chatScr = LinearLayout(this); chatScr.orientation = LinearLayout.VERTICAL
        chatScr.setBackgroundColor(WA_CHAT_BG)
        chatScr.visibility = View.GONE
        val headRow = LinearLayout(this); headRow.orientation = LinearLayout.HORIZONTAL
        headRow.setBackgroundColor(WA_HEAD)
        headRow.gravity = Gravity.CENTER_VERTICAL
        headRow.setPadding(dp(6), dp(8), dp(10), dp(8))
        val bBack = TextView(this)
        bBack.text = "←"; bBack.textSize = 22f; bBack.setTextColor(WA_TEXT)
        bBack.setPadding(dp(8), dp(4), dp(10), dp(4))
        chatAvatar = mkAvatar("?", 36, 16f)
        chatTitle = mkTitle("@peer", 17f)
        chatTitle.setTypeface(null, android.graphics.Typeface.BOLD)
        chatTitle.setPadding(dp(10), 0, 0, 0)
        // v0.3.19: subjudul "@username" kecil di bawah nama tampilan
        chatSub = TextView(this)
        chatSub.textSize = 12.5f; chatSub.setTextColor(WA_MUTED)
        chatSub.setPadding(dp(10), 0, 0, 0)
        // v0.3.7: ikon nelpon di header chat sekarang CHIP HIJAU
        // terang (#00a884) — dulu cuma emoji polos di atas header
        // gelap, kebaca redup/mati. Sekarang jelas hidup.
        fun callChip(emoji: String): TextView {
            val t = TextView(this)
            t.text = emoji; t.textSize = 17f
            t.gravity = Gravity.CENTER
            t.setPadding(dp(11), dp(5), dp(11), dp(5))
            val chipBg = GradientDrawable()
            chipBg.cornerRadius = dp(16).toFloat()
            chipBg.setColor(WA_ACCENT)
            t.background = chipBg
            return t
        }
        val bVoice = callChip("📞")
        val bVideo = callChip("🎥")
        headRow.addView(bBack, LinearLayout.LayoutParams(-2, -2))
        headRow.addView(chatAvatar)
        // v0.3.19: kolom nama + subjudul; ketuk avatar/nama →
        // info peer (termasuk "Simpan ke buku telepon").
        val headTexts = LinearLayout(this); headTexts.orientation = LinearLayout.VERTICAL
        headTexts.addView(chatTitle)
        headTexts.addView(chatSub)
        headRow.addView(headTexts, LinearLayout.LayoutParams(0, -2, 1f))
        val peerInfoTap = View.OnClickListener {
            val p = currentPeer
            if (p != null) showPeerInfo(p)
        }
        chatAvatar.setOnClickListener(peerInfoTap)
        headTexts.setOnClickListener(peerInfoTap)
        val chipLp1 = LinearLayout.LayoutParams(-2, -2); chipLp1.marginStart = dp(8)
        val chipLp2 = LinearLayout.LayoutParams(-2, -2); chipLp2.marginStart = dp(8)
        headRow.addView(bVoice, chipLp1)
        headRow.addView(bVideo, chipLp2)
        chatScr.addView(headRow)
        chatList = ListView(this); chatList.adapter = msgAdapter; chatList.divider = null
        chatList.setBackgroundColor(WA_CHAT_BG)
        chatScr.addView(chatList, LinearLayout.LayoutParams(-1, 0, 1f))
        val inputRow = LinearLayout(this); inputRow.orientation = LinearLayout.HORIZONTAL
        inputRow.setBackgroundColor(WA_HEAD)
        inputRow.gravity = Gravity.CENTER_VERTICAL
        inputRow.setPadding(dp(8), dp(8), dp(8), dp(8))
        fMsg = mkEdit("Ketik pesan...")
        // pill input ala WA: radius besar + warna #2a3942
        val pill = GradientDrawable(); pill.cornerRadius = dp(24).toFloat(); pill.setColor(WA_INPUT)
        fMsg.background = pill
        val bSend = TextView(this)
        bSend.text = "➤"; bSend.textSize = 20f; bSend.setTextColor(Color.WHITE)
        bSend.gravity = Gravity.CENTER
        val sendBg = GradientDrawable(); sendBg.shape = GradientDrawable.OVAL; sendBg.setColor(WA_ACCENT)
        bSend.background = sendBg
        val sendLp = LinearLayout.LayoutParams(dp(48), dp(48)); sendLp.leftMargin = dp(8)
        // v0.3.6: DUA tombol lampiran — 📷 Foto (picker khusus
        // foto/video ala galeri) dan 📎 File (picker SEMUA jenis
        // file: dokumen, arsip, APK — pola v0.3.5).
        val bFoto = TextView(this)
        bFoto.text = "📷"; bFoto.textSize = 20f; bFoto.setTextColor(WA_TEXT)
        bFoto.gravity = Gravity.CENTER
        bFoto.setPadding(dp(6), dp(6), dp(2), dp(6))
        inputRow.addView(bFoto, LinearLayout.LayoutParams(-2, -2))
        val bAttach = TextView(this)
        bAttach.text = "📎"; bAttach.textSize = 20f; bAttach.setTextColor(WA_TEXT)
        bAttach.gravity = Gravity.CENTER
        bAttach.setPadding(dp(4), dp(6), dp(2), dp(6))
        inputRow.addView(bAttach, LinearLayout.LayoutParams(-2, -2))
        inputRow.addView(fMsg, LinearLayout.LayoutParams(0, -2, 1f))
        inputRow.addView(bSend, sendLp)
        chatScr.addView(inputRow)
        root.addView(chatScr)
        bBack.setOnClickListener { showHome(true) }
        bSend.setOnClickListener { sendChat() }
        bFoto.setOnClickListener { pickVisual() }
        bAttach.setOnClickListener { pickMedia() }
        // ketuk pesan yang gagal → kirim ulang saat itu juga;
        // ketuk bubble media → buka penampil / unduh file.
        chatList.setOnItemClickListener { _, _, pos, _ ->
            val peer = currentPeer ?: return@setOnItemClickListener
            val msg = conversations[peer]?.msgs?.getOrNull(pos) ?: return@setOnItemClickListener
            if (msg.mine && msg.failed && !msg.deleted) {
                if (msg.mediaKind.isNotEmpty() && msg.mediaId.isEmpty()) {
                    // Gagalnya di tahap UPLOAD (frame chat belum pernah
                    // ada) → kirim ulang = upload ulang dari sumbernya.
                    if (msg.localUri.isEmpty()) {
                        toast("File sumber sudah tidak bisa diakses — kirim ulang lewat 📎")
                        return@setOnItemClickListener
                    }
                    D2Log.add("CHAT", "upload ulang media id=" + msg.id + " ke @" + peer)
                    msg.status = 0; msg.uploadPct = 0
                    saveConvs(); refreshChat()
                    uploadMediaFile(peer, msg)
                } else {
                    D2Log.add("CHAT", "kirim ulang pesan ⚠️ Gagal id=" + msg.id + " ke @" + peer)
                    dispatchChat(peer, msg)
                    toast("Pesan dikirim ulang")
                }
            } else if (msg.mediaKind.isNotEmpty() && msg.mediaId.isNotEmpty()) {
                openMedia(msg)
            }
        }
        // v0.3.7: TEKAN LAMA bubble → menu aksi pesan (WA): Salin
        // buat semua pesan; Hapus buat semua pesan (pesan sendiri =
        // hapus buat semua orang via relay chat-delete; pesan peer =
        // cuma hilang dari HP ini); Edit cuma buat pesan sendiri.
        // Placeholder pesan terhapus tidak punya menu.
        chatList.setOnItemLongClickListener { _, _, pos, _ ->
            val peer = currentPeer ?: return@setOnItemLongClickListener true
            val msg = conversations[peer]?.msgs?.getOrNull(pos) ?: return@setOnItemLongClickListener true
            if (msg.deleted) return@setOnItemLongClickListener true
            // v0.3.9: entri catatan panggilan BUKAN pesan — tidak ada
            // menu Salin/Edit/Hapus buat bubble sistem.
            if (msg.callKind.isNotEmpty()) return@setOnItemLongClickListener true
            showMsgMenu(peer, msg)
            true
        }
        bVoice.setOnClickListener { val p = currentPeer ?: return@setOnClickListener; initiateCall(p, "voice") }
        bVideo.setOnClickListener { val p = currentPeer ?: return@setOnClickListener; initiateCall(p, "video") }

        // ----- overlay panggilan -----
        callOverlay = FrameLayout(this); callOverlay.visibility = View.GONE
        callOverlay.setBackgroundColor(Color.BLACK)
        root.addView(callOverlay)

        // ----- penampil media layar penuh (v0.3.5) -----
        mediaScr = FrameLayout(this); mediaScr.visibility = View.GONE
        mediaScr.setBackgroundColor(Color.BLACK)
        mediaImg = ImageView(this); mediaImg.scaleType = ImageView.ScaleType.FIT_CENTER
        mediaScr.addView(mediaImg, FrameLayout.LayoutParams(-1, -1))
        mediaVideo = VideoView(this); mediaVideo.visibility = View.GONE
        val mc = android.widget.MediaController(this)
        mc.setAnchorView(mediaVideo); mediaVideo.setMediaController(mc)
        mediaScr.addView(mediaVideo, FrameLayout.LayoutParams(-1, -1))
        val bCloseMedia = TextView(this)
        bCloseMedia.text = "✕"; bCloseMedia.textSize = 24f; bCloseMedia.setTextColor(Color.WHITE)
        bCloseMedia.setPadding(dp(16), dp(12), dp(16), dp(12))
        val closeLp = FrameLayout.LayoutParams(-2, -2)
        closeLp.gravity = Gravity.TOP or Gravity.END
        mediaScr.addView(bCloseMedia, closeLp)
        bCloseMedia.setOnClickListener { closeMedia() }
        root.addView(mediaScr)

        // ----- pratinjau + keterangan kirim foto/video (v0.3.6) -----
        // Pola WA: sesudah milih foto/video, tampil pratinjau + kolom
        // keterangan; frame chat baru dibuat pas Kirim ditekan.
        capScr = FrameLayout(this); capScr.visibility = View.GONE
        capScr.setBackgroundColor(WA_CHAT_BG)
        val capCol = LinearLayout(this); capCol.orientation = LinearLayout.VERTICAL
        capCol.setPadding(dp(14), dp(14), dp(14), dp(14))
        capImg = ImageView(this); capImg.scaleType = ImageView.ScaleType.FIT_CENTER
        capImg.visibility = View.GONE
        capCol.addView(capImg, LinearLayout.LayoutParams(-1, 0, 1f))
        capVideo = VideoView(this); capVideo.visibility = View.GONE
        capCol.addView(capVideo, LinearLayout.LayoutParams(-1, 0, 1f))
        capTile = TextView(this); capTile.textSize = 17f; capTile.setTextColor(WA_TEXT)
        capTile.gravity = Gravity.CENTER; capTile.visibility = View.GONE
        capCol.addView(capTile, LinearLayout.LayoutParams(-1, 0, 1f))
        fCap = mkEdit("Tulis keterangan...")
        val capPill = GradientDrawable(); capPill.cornerRadius = dp(24).toFloat(); capPill.setColor(WA_INPUT)
        fCap.background = capPill
        capCol.addView(fCap, LinearLayout.LayoutParams(-1, -2))
        val capRow = LinearLayout(this); capRow.orientation = LinearLayout.HORIZONTAL
        capRow.setPadding(0, dp(10), 0, 0)
        val bCapCancel = TextView(this)
        bCapCancel.text = "Batal"; bCapCancel.textSize = 16f; bCapCancel.setTextColor(WA_MUTED)
        bCapCancel.gravity = Gravity.CENTER
        bCapCancel.setPadding(dp(18), dp(10), dp(18), dp(10))
        capRow.addView(bCapCancel, LinearLayout.LayoutParams(0, -2, 1f))
        val bCapSend = TextView(this)
        bCapSend.text = "Kirim ➤"; bCapSend.textSize = 16f; bCapSend.setTextColor(Color.WHITE)
        bCapSend.gravity = Gravity.CENTER
        val capSendBg = GradientDrawable(); capSendBg.cornerRadius = dp(24).toFloat(); capSendBg.setColor(WA_ACCENT)
        bCapSend.background = capSendBg
        bCapSend.setPadding(dp(22), dp(10), dp(22), dp(10))
        capRow.addView(bCapSend, LinearLayout.LayoutParams(0, -2, 1f))
        capCol.addView(capRow)
        capScr.addView(capCol, FrameLayout.LayoutParams(-1, -1))
        root.addView(capScr)
        bCapCancel.setOnClickListener { hideCapPreview() }
        bCapSend.setOnClickListener { sendCaptionedMedia() }

        // ----- layar panggilan masuk full-screen (gaya WA) -----
        incomingScr = FrameLayout(this); incomingScr.visibility = View.GONE
        // v0.3.14: gradasi layar panggilan masuk ngikutin tema —
        // gelap seperti dulu / terang WA pas tema terang. Tombol
        // terima/tolak tetap lingkaran hijau/merah teks putih.
        val incBg = GradientDrawable(
            GradientDrawable.Orientation.TOP_BOTTOM,
            if (darkTheme) intArrayOf(Color.rgb(31, 44, 52), Color.rgb(11, 20, 26))
            else intArrayOf(Color.rgb(240, 242, 245), Color.rgb(255, 255, 255))
        )
        incomingScr.background = incBg
        val incCol = LinearLayout(this); incCol.orientation = LinearLayout.VERTICAL
        incCol.gravity = Gravity.CENTER_HORIZONTAL
        incCol.setPadding(dp(24), dp(90), dp(24), dp(60))
        incAvatar = TextView(this)
        incAvatar.textSize = 44f; incAvatar.setTextColor(Color.WHITE)
        incAvatar.gravity = Gravity.CENTER
        val avBg = GradientDrawable(); avBg.shape = GradientDrawable.OVAL
        avBg.setColor(Color.rgb(0, 168, 132))
        incAvatar.background = avBg
        incCol.addView(incAvatar, LinearLayout.LayoutParams(dp(120), dp(120)))
        incName = mkTitle("@user", 26f); incName.gravity = Gravity.CENTER
        incName.setTextColor(if (darkTheme) Color.WHITE else WA_TEXT)
        incCol.addView(incName, colLp())
        incKind = mkTitle("Panggilan suara d2cat", 15f); incKind.gravity = Gravity.CENTER
        incKind.setTextColor(if (darkTheme) Color.rgb(207, 216, 220) else WA_MUTED)
        incCol.addView(incKind, colLp())
        val spacer = View(this)
        incCol.addView(spacer, LinearLayout.LayoutParams(-1, 0, 1f))
        val incBtnRow = LinearLayout(this); incBtnRow.orientation = LinearLayout.HORIZONTAL
        incBtnRow.gravity = Gravity.CENTER
        fun roundBtn(emoji: String, bgColor: Int, rotate: Float): TextView {
            val t = TextView(this)
            t.text = emoji; t.textSize = 30f; t.gravity = Gravity.CENTER
            t.rotation = rotate
            val d = GradientDrawable(); d.shape = GradientDrawable.OVAL; d.setColor(bgColor)
            t.background = d
            return t
        }
        val bDecline = roundBtn("📞", Color.rgb(224, 30, 38), 135f)
        val bAccept = roundBtn("📞", Color.rgb(0, 168, 132), 0f)
        val declineCol = LinearLayout(this); declineCol.orientation = LinearLayout.VERTICAL
        declineCol.gravity = Gravity.CENTER_HORIZONTAL
        declineCol.addView(bDecline, LinearLayout.LayoutParams(dp(72), dp(72)))
        val declineLbl = mkTitle("Tolak", 13f); declineLbl.setTextColor(if (darkTheme) Color.WHITE else WA_TEXT)
        declineCol.addView(declineLbl)
        val acceptCol = LinearLayout(this); acceptCol.orientation = LinearLayout.VERTICAL
        acceptCol.gravity = Gravity.CENTER_HORIZONTAL
        acceptCol.addView(bAccept, LinearLayout.LayoutParams(dp(72), dp(72)))
        val acceptLbl = mkTitle("Terima", 13f); acceptLbl.setTextColor(if (darkTheme) Color.WHITE else WA_TEXT)
        acceptCol.addView(acceptLbl)
        incBtnRow.addView(declineCol, LinearLayout.LayoutParams(0, -2, 1f))
        incBtnRow.addView(acceptCol, LinearLayout.LayoutParams(0, -2, 1f))
        incCol.addView(incBtnRow, colLp())
        incomingScr.addView(incCol, FrameLayout.LayoutParams(-1, -1))
        root.addView(incomingScr)
        bDecline.setOnClickListener { declineIncoming() }
        bAccept.setOnClickListener { acceptIncoming() }

        // ----- layar Log (bukti diagnostik, gaya halaman log d2xray) --
        logScr = LinearLayout(this); logScr.orientation = LinearLayout.VERTICAL
        logScr.setBackgroundColor(WA_BG)
        logScr.visibility = View.GONE
        val logHead = LinearLayout(this); logHead.orientation = LinearLayout.HORIZONTAL
        logHead.setBackgroundColor(WA_HEAD)
        logHead.gravity = Gravity.CENTER_VERTICAL
        logHead.setPadding(dp(6), dp(8), dp(10), dp(8))
        val bLogBack = TextView(this)
        bLogBack.text = "←"; bLogBack.textSize = 22f; bLogBack.setTextColor(WA_TEXT)
        bLogBack.setPadding(dp(8), dp(4), dp(10), dp(4))
        val logTitle = mkTitle("Log d2cat", 17f)
        logTitle.setTypeface(null, android.graphics.Typeface.BOLD)
        val bLogCopy = TextView(this)
        bLogCopy.text = "Salin"; bLogCopy.textSize = 14f; bLogCopy.setTextColor(WA_MUTED)
        bLogCopy.setPadding(dp(10), dp(6), dp(8), dp(6))
        val bLogClear = TextView(this)
        bLogClear.text = "Hapus"; bLogClear.textSize = 14f; bLogClear.setTextColor(WA_MUTED)
        bLogClear.setPadding(dp(10), dp(6), dp(4), dp(6))
        logHead.addView(bLogBack, LinearLayout.LayoutParams(-2, -2))
        logHead.addView(logTitle, LinearLayout.LayoutParams(0, -2, 1f))
        logHead.addView(bLogCopy, LinearLayout.LayoutParams(-2, -2))
        logHead.addView(bLogClear, LinearLayout.LayoutParams(-2, -2))
        logScr.addView(logHead)
        logScroll = android.widget.ScrollView(this)
        logText = TextView(this)
        logText.textSize = 11.5f
        logText.setTextColor(WA_TEXT)
        logText.typeface = android.graphics.Typeface.MONOSPACE
        logText.setPadding(dp(10), dp(8), dp(10), dp(8))
        logText.setTextIsSelectable(true)
        logScroll.addView(logText)
        logScr.addView(logScroll, LinearLayout.LayoutParams(-1, 0, 1f))
        root.addView(logScr)
        bLogBack.setOnClickListener { showHome(true) }
        bLogCopy.setOnClickListener {
            val cm = getSystemService(Context.CLIPBOARD_SERVICE) as android.content.ClipboardManager
            cm.setPrimaryClip(android.content.ClipData.newPlainText("d2cat log", D2Log.text()))
            toast("Log disalin — tempel & kirim ke Pepper")
        }
        bLogClear.setOnClickListener { D2Log.clear(); refreshLogView() }

        setContentView(root)
        // v0.3.18: tentukan layar PERTAMA di sini, bukan bawaan
        // visibilitas connectScr: ada token tersimpan → layar boot
        // yang tampil selama sesi dipulihkan (auth-ok/auth-error/
        // syncFromService yang memindahkan ke home/login).
        // v0.3.19: tidak ada token → layar SAMBUTAN (alur WA: user
        // baru daftar bertahap; user lama masuk lewat "Masuk").
        if (!prefs.getString("token", null).isNullOrEmpty()) showOnly(bootScr)
        else showOnly(welcomeScr)
        // v0.3.14: bar status ngikutin tema — warnanya WA_HEAD;
        // tema terang butuh ikon status GELAP biar kebaca.
        try {
            window.statusBarColor = WA_HEAD
            if (!darkTheme) {
                @Suppress("DEPRECATION")
                window.decorView.systemUiVisibility = window.decorView.systemUiVisibility or
                    View.SYSTEM_UI_FLAG_LIGHT_STATUS_BAR
            }
        } catch (e: Exception) { /* abaikan */ }
    }

    // v0.3.14: ganti tema terang/gelap — disimpan di prefs
    // "themeDark" (default true = tampilan lama), diterapkan
    // dengan recreate(): semua keadaan hidup ada di ChatService
    // + prefs, jadi activity yang lahir ulang pulih sendiri
    // (syncFromService). Di tengah panggilan DITOLAK — WebView
    // panggilan akan ikut mati kalau activity dibuat ulang.
    private fun toggleTheme() {
        if (callOverlay.visibility == View.VISIBLE || incomingScr.visibility == View.VISIBLE) {
            toast("Akhiri panggilan dulu buat ganti tema")
            return
        }
        darkTheme = !darkTheme
        prefs.edit().putBoolean("themeDark", darkTheme).apply()
        D2Log.add("APP", "tema diganti → " + if (darkTheme) "GELAP 🌙" else "TERANG ☀️")
        recreate()
    }

    // v0.3.14: konteks dialog bertema aplikasi (bukan tema
    // sistem) — AlertDialog tidak belang pas tema diganti.
    private fun dlgCtx(): Context = android.view.ContextThemeWrapper(this,
        if (darkTheme) android.R.style.Theme_Material_Dialog
        else android.R.style.Theme_Material_Light_Dialog)

    private fun refreshLogView() {
        if (!::logText.isInitialized) return
        logText.text = D2Log.text()
        logScroll.post { logScroll.fullScroll(View.FOCUS_DOWN) }
    }
    private fun showLog() {
        showOnly(logScr)
        refreshLogView()
    }

    private fun showOnly(v: View) {
        for (scr in listOf(connectScr, bootScr, welcomeScr, regScr, contactsScr, homeScr, chatScr, logScr)) scr.visibility = if (scr === v) View.VISIBLE else View.GONE
        // v0.3.13: terbitkan percakapan yang sedang terbuka ke
        // service — keputusan notifikasi pesan membaca ini (pesan
        // dari percakapan yang lagi dibuka tidak dinotifikasikan).
        ChatService.uiOpenConv = if (v === chatScr) currentPeer else null
    }
    private fun showHome(chatsTab: Boolean = true) {
        showOnly(homeScr)
        chatsPanel.visibility = if (chatsTab) View.VISIBLE else View.GONE
        onlinePanel.visibility = if (chatsTab) View.GONE else View.VISIBLE
        tabChatsLbl.setTextColor(if (chatsTab) WA_ACCENT else WA_MUTED)
        tabOnlineLbl.setTextColor(if (chatsTab) WA_MUTED else WA_ACCENT)
        tabChatsLine.setBackgroundColor(if (chatsTab) WA_ACCENT else Color.TRANSPARENT)
        tabOnlineLine.setBackgroundColor(if (chatsTab) Color.TRANSPARENT else WA_ACCENT)
        if (chatsTab) convAdapter.notifyDataSetChanged()
    }

    // ---------- v0.3.19: alur daftar bertahap ala WA ----------
    private fun showRegStep(step: Int) {
        regStep = step
        regStepLbl.text = "Langkah " + step + " dari 4"
        regStatus.text = ""
        regUserStatus.text = ""
        when (step) {
            1 -> {
                regStepTitle.text = "Nama lengkap kamu"
                regStepHint.text = "Nama ini yang dilihat orang di daftar chat & pas kamu nelpon."
                fRegStep.hint = "nama lengkap"
                fRegStep.inputType = android.text.InputType.TYPE_CLASS_TEXT or
                    android.text.InputType.TYPE_TEXT_VARIATION_PERSON_NAME
                fRegStep.setText(regNameV)
                bRegNext.text = "Lanjut"
            }
            2 -> {
                regStepTitle.text = "Pilih username"
                regStepHint.text = "Username = alamat kamu: orang nyari, nyimpan & nelpon kamu pakai @username ini."
                fRegStep.hint = "username (jadi @kamu)"
                fRegStep.inputType = android.text.InputType.TYPE_CLASS_TEXT or
                    android.text.InputType.TYPE_TEXT_VARIATION_VISIBLE_PASSWORD
                fRegStep.setText(regUserV)
                bRegNext.text = "Lanjut"
                if (regUserV.isNotEmpty()) scheduleUsernameCheck()
            }
            3 -> {
                regStepTitle.text = "Email kamu"
                regStepHint.text = "Buat login cadangan — masuk bisa pakai username atau email."
                fRegStep.hint = "email"
                fRegStep.inputType = android.text.InputType.TYPE_CLASS_TEXT or
                    android.text.InputType.TYPE_TEXT_VARIATION_EMAIL_ADDRESS
                fRegStep.setText(regEmailV)
                bRegNext.text = "Lanjut"
            }
            else -> {
                regStepTitle.text = "Buat password"
                regStepHint.text = "Minimal 4 karakter."
                fRegStep.hint = "password"
                fRegStep.inputType = android.text.InputType.TYPE_CLASS_TEXT or
                    android.text.InputType.TYPE_TEXT_VARIATION_PASSWORD
                fRegStep.setText(regPwV)
                bRegNext.text = "Daftar & Masuk"
            }
        }
        fRegStep.setSelection(fRegStep.text.length)
        showOnly(regScr)
    }

    private fun regBack() {
        when (regStep) {
            1 -> regNameV = fRegStep.text.toString()
            2 -> regUserV = fRegStep.text.toString()
            3 -> regEmailV = fRegStep.text.toString()
            else -> regPwV = fRegStep.text.toString()
        }
        if (regStep > 1) showRegStep(regStep - 1) else showOnly(welcomeScr)
    }

    private fun regNext() {
        when (regStep) {
            1 -> {
                val v = fRegStep.text.toString().trim()
                if (v.isEmpty()) { regStatus.text = "⚠️ Nama tidak boleh kosong"; return }
                regNameV = v
                showRegStep(2)
            }
            2 -> {
                val v = cleanName(fRegStep.text.toString())
                if (!v.matches(Regex("^[A-Za-z0-9_]{3,20}$"))) {
                    regUserStatus.text = "❌ Username 3-20 huruf/angka/underscore"
                    regUserStatus.setTextColor(TH_ERR)
                    return
                }
                regUserV = v
                // Cek terakhir sebelum lanjut: tanya server (HTTP).
                // Ceknya gagal (jaringan) → tetap lanjut; server
                // yang memutuskan pas register beneran.
                bRegNext.isEnabled = false
                regUserStatus.text = "Mengecek @" + v + "…"
                regUserStatus.setTextColor(WA_MUTED)
                checkUsernameHttp(v) { exists ->
                    bRegNext.isEnabled = true
                    if (exists == true) {
                        regUserStatus.text = "❌ @" + v + " sudah dipakai — coba yang lain"
                        regUserStatus.setTextColor(TH_ERR)
                    } else {
                        showRegStep(3)
                    }
                }
            }
            3 -> {
                val v = fRegStep.text.toString().trim()
                if (!v.contains("@") || !v.substringAfter("@").contains(".")) {
                    regStatus.text = "⚠️ Format email salah"; return
                }
                regEmailV = v
                showRegStep(4)
            }
            else -> {
                val v = fRegStep.text.toString()
                if (v.length < 4) { regStatus.text = "⚠️ Password minimal 4 karakter"; return }
                regPwV = v
                submitRegistration()
            }
        }
    }

    // Cek username live pas langkah 2 (debounce 700 md): tanya
    // endpoint HTTP /api/user-exists (belum ada sesi di titik ini).
    private fun scheduleUsernameCheck() {
        val seq = ++regCheckSeq
        val candidate = cleanName(fRegStep.text.toString())
        if (candidate.isEmpty()) { regUserStatus.text = ""; return }
        if (!candidate.matches(Regex("^[A-Za-z0-9_]{3,20}$"))) {
            regUserStatus.text = "❌ Username 3-20 huruf/angka/underscore"
            regUserStatus.setTextColor(TH_ERR)
            return
        }
        regUserStatus.text = "Mengecek @" + candidate + "…"
        regUserStatus.setTextColor(WA_MUTED)
        ui.postDelayed({
            if (seq != regCheckSeq || regStep != 2) return@postDelayed
            if (cleanName(fRegStep.text.toString()) != candidate) return@postDelayed
            checkUsernameHttp(candidate) { exists ->
                if (seq != regCheckSeq || regStep != 2) return@checkUsernameHttp
                if (cleanName(fRegStep.text.toString()) != candidate) return@checkUsernameHttp
                when (exists) {
                    true -> {
                        regUserStatus.text = "❌ @" + candidate + " sudah dipakai"
                        regUserStatus.setTextColor(TH_ERR)
                    }
                    false -> {
                        regUserStatus.text = "✅ @" + candidate + " tersedia"
                        regUserStatus.setTextColor(WA_ACCENT)
                    }
                    null -> regUserStatus.text = ""
                }
            }
        }, 700)
    }

    // GET /api/user-exists — null = ceknya sendiri gagal (jaringan/
    // server), true/false = jawaban server.
    private fun checkUsernameHttp(username: String, cb: (Boolean?) -> Unit) {
        thread {
            var result: Boolean? = null
            try {
                val u = URL(serverBase.trimEnd('/') + "/api/user-exists?u=" +
                    URLEncoder.encode(username, "UTF-8"))
                val conn = u.openConnection() as HttpURLConnection
                conn.connectTimeout = 6000; conn.readTimeout = 6000
                conn.requestMethod = "GET"
                val code = conn.responseCode
                val body = (if (code in 200..299) conn.inputStream else conn.errorStream)
                    ?.bufferedReader()?.readText() ?: ""
                conn.disconnect()
                val o = JSONObject(body)
                if (o.optBoolean("ok")) result = o.optBoolean("exists")
            } catch (e: Exception) { result = null }
            val r = result
            runOnUiThread { cb(r) }
        }
    }

    private fun submitRegistration() {
        pendingAuth = JSONObject().put("type", "register")
            .put("username", regUserV)
            .put("email", regEmailV)
            .put("password", regPwV)
            .put("name", regNameV)
        fromRegistration = true
        loggedOut = false
        regStatus.text = "Menghubungkan..."
        startConnection()
    }

    // ---------- v0.3.19: buku telepon (layar + dialog) ----------
    private fun showContacts() {
        contactsAdapter.notifyDataSetChanged()
        showOnly(contactsScr)
        if (contacts.isEmpty()) toast("Buku telepon masih kosong — ketuk ＋ Tambah")
    }

    private fun promptAddContact() {
        val input = EditText(dlgCtx())
        input.hint = "username / @username"
        input.setSingleLine(true)
        AlertDialog.Builder(dlgCtx())
            .setTitle("Tambah kontak")
            .setMessage("Cuma user yang SUDAH terdaftar yang bisa disimpan.")
            .setView(input)
            .setPositiveButton("Cek & Simpan") { _, _ ->
                val name = cleanName(input.text.toString())
                if (name.isEmpty()) {
                    toast("Ketik username dulu")
                } else if (name.equals(myName, ignoreCase = true)) {
                    toast("Itu username kamu sendiri")
                } else if (contactOf(name) != null) {
                    toast("@" + name + " sudah ada di buku telepon")
                } else {
                    pendingContactCheck = name
                    ensureConnected {
                        sendWs(JSONObject().put("type", "user-exists").put("to", name).toString())
                    }
                }
            }
            .setNegativeButton("Batal", null)
            .show()
    }

    // Langkah terakhir tambah kontak: nama simpanan (bawaan = nama
    // profil orangnya, boleh diganti).
    private fun promptSaveContactName(canonical: String) {
        val input = EditText(dlgCtx())
        input.setSingleLine(true)
        input.setText(peerNames[canonical.lowercase()] ?: canonical)
        input.setSelection(input.text.length)
        AlertDialog.Builder(dlgCtx())
            .setTitle("Simpan @" + canonical)
            .setMessage("Nama simpanan buat kontak ini:")
            .setView(input)
            .setPositiveButton("Simpan") { _, _ ->
                saveContact(canonical, input.text.toString())
                toast("📖 @" + canonical + " disimpan di buku telepon")
                if (::contactsScr.isInitialized && contactsScr.visibility == View.VISIBLE)
                    contactsAdapter.notifyDataSetChanged()
                if (currentPeer?.equals(canonical, ignoreCase = true) == true) refreshChatHeader()
            }
            .setNegativeButton("Batal", null)
            .show()
    }

    private fun showContactMenu(c: Contact) {
        val items = arrayOf("✏️ Ganti nama simpanan", "📞 Panggil", "🎥 Video", "🗑 Hapus dari buku telepon")
        AlertDialog.Builder(dlgCtx())
            .setTitle(displayNameOf(c.username) + " (@" + c.username + ")")
            .setItems(items) { _, which ->
                when (which) {
                    0 -> promptRenameContact(c)
                    1 -> initiateCall(c.username, "voice")
                    2 -> initiateCall(c.username, "video")
                    3 -> {
                        contacts.remove(c)
                        saveContacts()
                        toast("Kontak @" + c.username + " dihapus dari buku telepon")
                    }
                }
            }
            .show()
    }

    private fun promptRenameContact(c: Contact) {
        val input = EditText(dlgCtx())
        input.setSingleLine(true)
        input.setText(c.savedName)
        input.setSelection(input.text.length)
        AlertDialog.Builder(dlgCtx())
            .setTitle("Nama simpanan @" + c.username)
            .setView(input)
            .setPositiveButton("Simpan") { _, _ ->
                val v = input.text.toString().trim()
                if (v.isNotEmpty()) {
                    c.savedName = v
                    saveContacts()
                    convAdapter.notifyDataSetChanged()
                    if (currentPeer?.equals(c.username, ignoreCase = true) == true) refreshChatHeader()
                }
            }
            .setNegativeButton("Batal", null)
            .show()
    }

    // Info peer dari header chat: nama, @username, status online +
    // aksi simpan ke buku telepon / panggil.
    private fun showPeerInfo(peer: String) {
        val inBook = contactOf(peer) != null
        val online = onlineUsers.any { it.equals(peer, ignoreCase = true) }
        val items = arrayOf(
            if (inBook) "✏️ Ganti nama simpanan" else "📖 Simpan ke buku telepon",
            "📞 Panggil", "🎥 Video"
        )
        AlertDialog.Builder(dlgCtx())
            .setTitle(displayNameOf(peer))
            .setMessage("@" + peer + if (online) " • online" else "")
            .setItems(items) { _, which ->
                when (which) {
                    0 -> {
                        val c = contactOf(peer)
                        if (c != null) promptRenameContact(c) else promptSaveContactName(peer)
                    }
                    1 -> initiateCall(peer, "voice")
                    2 -> initiateCall(peer, "video")
                }
            }
            .setNegativeButton("Tutup", null)
            .show()
    }

    // ---------- v0.3.19: Edit Profil (nama tampilan saya) ----------
    private fun showEditProfile() {
        val input = EditText(dlgCtx())
        input.setSingleLine(true)
        input.hint = "nama lengkap"
        input.setText(myDisplayName ?: "")
        input.setSelection(input.text.length)
        AlertDialog.Builder(dlgCtx())
            .setTitle("Edit Profil")
            .setMessage("Kamu login sebagai @" + (myName ?: "") +
                ". Nama tampilan dilihat orang di daftar chat, kontak & layar panggilan." +
                " Kosongkan buat kembali ke @username.")
            .setView(input)
            .setPositiveButton("Simpan") { _, _ ->
                val v = input.text.toString().trim()
                ensureConnected {
                    sendWs(JSONObject().put("type", "set-name").put("name", v).toString())
                }
            }
            .setNegativeButton("Batal", null)
            .show()
    }

    // Header chat: nama tampilan besar + "@username" kecil
    // (+ "• online") di bawahnya, gaya WA.
    private fun refreshChatHeader() {
        val peer = currentPeer ?: return
        chatTitle.text = displayNameOf(peer)
        val online = onlineUsers.any { it.equals(peer, ignoreCase = true) }
        chatSub.text = "@" + peer + if (online) " • online" else ""
        chatAvatar.text = peer.firstOrNull()?.uppercaseChar()?.toString() ?: "?"
        (chatAvatar.background as? GradientDrawable)?.setColor(avatarColor(peer))
    }

    // ---------- koneksi (dimiliki ChatService, bukan activity) ----------
    // Kebenaran soal koneksi ada di SERVICE, bukan di flag activity:
    // flag `authed` activity bisa basi (auth-ok kelewat pas activity
    // dibuat ulang) sementara service sehat-sehat saja — dulu itu bikin
    // aksi ke-parkir selamanya. Sekarang tanya langsung ke service.
    private fun socketReady(): Boolean = ChatService.instance?.isAlive() == true

    // Service sudah authed tapi activity belum tahu (activity dibuat
    // ulang pas service tetap hidup) → sinkronkan tampilan dari service.
    private fun syncFromService() {
        val s = svc ?: ChatService.instance ?: return
        if (s.isAuthed && !authed) {
            authed = true; connecting = false
            myName = s.authedUser
            homeTitle.text = "🐱 d2cat — @" + (myName ?: "")
            usersTitle.text = "Online — kamu @" + (myName ?: "")
            connStatus.text = "Login sebagai @" + (myName ?: "")
            if (chatScr.visibility != View.VISIBLE &&
                incomingScr.visibility != View.VISIBLE &&
                callOverlay.visibility != View.VISIBLE) showHome(true)
            convAdapter.notifyDataSetChanged()
            processPendingOpenConv()
        }
    }

    // Nyalakan service + bind; begitu terhubung, pendingAuth dikirim
    // service (register/login/auth-token).
    private fun startConnection() {
        connecting = true
        val intent = Intent(this, ChatService::class.java)
        startForegroundService(intent)
        val s = svc
        if (svcBound && s != null) {
            val p = pendingAuth
            if (p != null && !loggedOut) s.connect(serverBase, p)
        } else {
            try { bindService(intent, svcConn, Context.BIND_AUTO_CREATE) } catch (e: Exception) { /* abaikan */ }
        }
    }

    // Jalanin aksi sekarang kalau socket sehat; kalau mati, sambung
    // ulang diam-diam pakai token, aksi jalan begitu auth-ok balik.
    private fun ensureConnected(action: () -> Unit) {
        if (socketReady()) { action(); return }
        pendingAfterAuth = action
        val token = prefs.getString("token", null)
        if (!token.isNullOrEmpty() && !loggedOut) {
            if (!connecting) {
                pendingAuth = JSONObject().put("type", "auth").put("token", token)
                startConnection()
            }
        } else {
            pendingAfterAuth = null
            toast("Belum terhubung — login dulu")
        }
    }

    override fun onResume() {
        super.onResume()
        // v0.3.17: balik dari Pengaturan izin pasang APK → kalau
        // izinnya sudah aktif, lanjutkan prompt pasang yang
        // tertunda; kalau belum, lupakan (user bisa ketuk lagi
        // berkas APK-nya).
        if (pendingInstallAwait) {
            pendingInstallAwait = false
            val pf = pendingInstallFile
            pendingInstallFile = null
            if (pf != null) {
                if (packageManager.canRequestPackageInstalls()) fireInstallIntent(pf)
                else toast("Izin pasang APK belum aktif — ketuk lagi berkas APK-nya buat mencoba lagi")
            }
        }
        ChatService.uiForeground = true
        svc?.flushPendingToUi()
        syncFromService()
        // Ada panggilan masuk yang tadi cuma bisa dititipkan service
        // (activity lagi di background, peluncuran langsung kehalang
        // Android) → tampilkan layar panggilan masuk sekarang.
        val po = svc?.takePendingOffer()
        if (po != null && callOverlay.visibility != View.VISIBLE &&
            incomingScr.visibility != View.VISIBLE) {
            incomingFrom = po.first
            incomingMode = po.second
            incomingOfferJson = po.third
            showIncoming(po.first, po.second)
        }
        // Balik ke foreground: kalau service bilang socket mati, sambung
        // ulang pakai token; kalau sehat, segarkan daftar online + ping.
        if (!loggedOut && !authed && !connecting) {
            val token = prefs.getString("token", null)
            if (!token.isNullOrEmpty()) {
                pendingAuth = JSONObject().put("type", "auth").put("token", token)
                startConnection()
            }
        } else if (socketReady()) {
            sendWs(JSONObject().put("type", "users").toString())
            sendWs(JSONObject().put("type", "ping").toString())
        }
    }

    override fun onPause() {
        ChatService.uiForeground = false
        super.onPause()
    }

    private fun handleMsg(m: JSONObject) {
        when (m.optString("type")) {
            "auth-ok" -> {
                authed = true; connecting = false
                myName = m.optString("username")
                // v0.3.19: nama tampilan saya dari server (akun lama
                // tanpa nama → kosong → tampil @username seperti dulu).
                val srvName = m.optString("name", "")
                myDisplayName = srvName.takeIf { it.isNotEmpty() }
                prefs.edit().putString("myname", myDisplayName ?: "").apply()
                fromRegistration = false
                D2Log.add("AUTH", "auth-ok sampai di activity sebagai @" + (myName ?: ""))
                val token = m.optString("token", "")
                prefs.edit()
                    .putString("server", serverBase)
                    .putString("username", myName)
                    .apply()
                if (token.isNotEmpty()) prefs.edit().putString("token", token).apply()
                homeTitle.text = "🐱 d2cat — @" + (myName ?: "")
                usersTitle.text = "Online — kamu @" + (myName ?: "")
                connStatus.text = "Login sebagai @" + (myName ?: "")
                if (chatScr.visibility != View.VISIBLE) showHome(true)
                convAdapter.notifyDataSetChanged()
                val act = pendingAfterAuth; pendingAfterAuth = null
                act?.invoke()
                processPendingOpenConv()
            }
            "auth-error" -> {
                val err = m.optString("error", "Auth gagal")
                D2Log.add("AUTH", "auth-error sampai di activity: " + err)
                connecting = false
                pendingAfterAuth = null
                connStatus.text = "⚠️ " + err
                toast(err)
                // token basi → buang, tampilkan form
                prefs.edit().remove("token").apply()
                // v0.3.19: pendaftaran yang gagal balik ke layar
                // daftar (langkah terakhir) — bukan form login.
                if (fromRegistration) {
                    fromRegistration = false
                    regStatus.text = "⚠️ " + err
                    showOnly(regScr)
                } else {
                    showOnly(connectScr)
                }
            }
            "users" -> {
                val arr = m.optJSONArray("list")
                onlineUsers.clear()
                if (arr != null) for (i in 0 until arr.length()) {
                    val u = arr.optString(i)
                    if (u.isNotEmpty() && u != myName) onlineUsers.add(u)
                }
                // v0.3.19: peta nama tampilan (payload aditif
                // "names"). User online yang TIDAK ada di peta =
                // tidak punya nama → entri lokalnya dibuang (nama
                // bisa dicabut pemiliknya lewat Edit Profil).
                val namesObj = m.optJSONObject("names")
                var namesChanged = false
                for (u in onlineUsers) {
                    val n = namesObj?.optString(u, "") ?: ""
                    val k = u.lowercase()
                    if (n.isNotEmpty()) {
                        if (peerNames[k] != n) { peerNames[k] = n; namesChanged = true }
                    } else if (peerNames.remove(k) != null) namesChanged = true
                }
                val myN = myName?.let { namesObj?.optString(it, "") }
                if (!myN.isNullOrEmpty() && myN != myDisplayName) {
                    myDisplayName = myN
                    prefs.edit().putString("myname", myN).apply()
                }
                if (namesChanged) {
                    savePeerNames()
                    convAdapter.notifyDataSetChanged()
                    if (::contactsList.isInitialized) contactsAdapter.notifyDataSetChanged()
                    if (currentPeer != null && chatScr.visibility == View.VISIBLE) refreshChatHeader()
                }
                onlineAdapter.notifyDataSetChanged()
                if (::contactsList.isInitialized && contactsScr.visibility == View.VISIBLE)
                    contactsAdapter.notifyDataSetChanged()
            }
            "profile" -> {
                // v0.3.19: jawaban set-name (Edit Profil) — nama
                // saya berubah; server juga broadcast users baru.
                val n = m.optString("name", "")
                myDisplayName = n.takeIf { it.isNotEmpty() }
                prefs.edit().putString("myname", myDisplayName ?: "").apply()
                toast(if (myDisplayName != null) "👤 Nama disimpan: " + myDisplayName
                      else "👤 Nama dihapus — tampil sebagai @" + (myName ?: ""))
            }
            "chat" -> {
                val from = m.optString("from"); val body = m.optString("body")
                val ts = if (m.has("ts")) m.optLong("ts") else System.currentTimeMillis()
                val viewing = currentPeer == from && chatScr.visibility == View.VISIBLE
                // v0.3.5: frame chat bisa membawa media (foto/video/
                // file) — objeknya diparse ke field pesan yang sama
                // persis seperti pesan keluar.
                val media = m.optJSONObject("media")
                D2Log.add("CHAT", "chat MASUK dari @" + from +
                    (if (m.optBoolean("offline")) " (antar antrean offline)" else "") +
                    (if (media != null) " [media " + media.optString("kind") + " " +
                        media.optString("id") + "]" else "") +
                    ": \"" + body.take(30) + "\"")
                // v0.3.19: label pengirim di toast = nama tampilan
                // (dengan @username di belakangnya kalau beda).
                val dnFrom = displayNameOf(from)
                val fromLabel = if (dnFrom != from) dnFrom + " (@" + from + ")" else "@" + from
                if (media != null) {
                    addMsg(from, false, body, ts, m.optString("id"),
                        mediaId = media.optString("id"), mediaKind = media.optString("kind"),
                        mediaMime = media.optString("mime"), mediaName = media.optString("name"),
                        mediaSize = media.optLong("size"))
                    if (!viewing) toast("💬 " + fromLabel + ": " + when (media.optString("kind")) {
                        "image" -> "📷 Foto"
                        "video" -> "🎬 Video"
                        else -> "📄 " + media.optString("name").ifEmpty { "File" }
                    })
                } else {
                    addMsg(from, false, body, ts, m.optString("id"))
                    if (!viewing) toast("💬 " + fromLabel + ": " + body)
                }
            }
            "call-log" -> {
                // v0.3.9: catatan panggilan dari Hub (missed buat
                // penerima / declined buat penelepon) → entri bubble
                // sistem persisten di percakapan peer-nya.
                val from = m.optString("from")
                val outcome = m.optString("outcome", "missed")
                val mode = m.optString("mode", "voice")
                val ts = if (m.has("ts")) m.optLong("ts") else System.currentTimeMillis()
                D2Log.add("CALL", "call-log dari server: @" + from + " outcome=" + outcome +
                    " mode=" + mode + (if (m.optBoolean("offline")) " (antar antrean offline)" else ""))
                if (from.isNotEmpty()) {
                    addCallLog(from, outcome, mode, ts)
                    val viewing = currentPeer == from && chatScr.visibility == View.VISIBLE
                    if (outcome == "missed" && !viewing) {
                        val dnF = displayNameOf(from)
                        toast("📞 Panggilan tak terjawab dari " +
                            if (dnF != from) dnF + " (@" + from + ")" else "@" + from)
                    }
                }
            }
            "chat-delete" -> {
                // v0.3.7: peer menghapus pesannya buat semua orang →
                // bubble di sini jadi placeholder "🚫 Pesan ini telah
                // dihapus" (isi + media dibersihkan, id dipertahankan
                // supaya relay ganda tidak mengubah apa-apa lagi).
                val from = m.optString("from"); val id = m.optString("id")
                D2Log.add("CHAT", "chat-delete dari @" + from + " id=" + id)
                val msg = conversations[from]?.msgs?.firstOrNull { !it.mine && it.id == id && id.isNotEmpty() }
                if (msg != null && !msg.deleted) {
                    msg.deleted = true
                    msg.body = ""
                    msg.mediaId = ""; msg.mediaKind = ""; msg.mediaMime = ""
                    msg.mediaName = ""; msg.mediaSize = 0
                    saveConvs()
                    convAdapter.notifyDataSetChanged()
                    if (currentPeer == from && chatScr.visibility == View.VISIBLE) refreshChat()
                }
            }
            "chat-edit" -> {
                // v0.3.7: peer mengedit pesannya → teks/keterangan di
                // bubble ini diperbarui di tempat + penanda "diedit".
                val from = m.optString("from"); val id = m.optString("id")
                val newBody = m.optString("body")
                D2Log.add("CHAT", "chat-edit dari @" + from + " id=" + id + ": \"" + newBody.take(30) + "\"")
                val msg = conversations[from]?.msgs?.firstOrNull { !it.mine && it.id == id && id.isNotEmpty() }
                if (msg != null && !msg.deleted) {
                    msg.body = newBody
                    msg.edited = true
                    saveConvs()
                    convAdapter.notifyDataSetChanged()
                    if (currentPeer == from && chatScr.visibility == View.VISIBLE) refreshChat()
                }
            }
            "chat-ack" -> {
                // Tanda terima server buat pesan keluar: delivered /
                // queued / error. Cocokkan by id; kalau id tidak ketemu
                // (ack dari frame tanpa id), pakai pesan 🕐 tertua buat
                // peer itu — ack datang berurutan per socket.
                val to = m.optString("to")
                val st = m.optString("status")
                val ackId = m.optString("id")
                D2Log.add("CHAT", "chat-ack diterima: to=@" + to + " status=" + st + " id=" + ackId)
                val conv = conversations[to]
                val msg = conv?.msgs?.lastOrNull { it.mine && it.id == ackId && it.status == 0 }
                    ?: conv?.msgs?.firstOrNull { it.mine && it.status == 0 }
                if (msg != null) {
                    cancelAckTimer(msg.id)
                    msg.status = when (st) {
                        "delivered" -> 2
                        "queued" -> 1
                        "error" -> 3
                        else -> msg.status
                    }
                    if (st == "error") {
                        toast("⚠️ @" + to + if (m.optString("reason") == "not_registered")
                            " belum terdaftar" else " gagal terkirim")
                    }
                    saveConvs()
                    convAdapter.notifyDataSetChanged()
                    if (currentPeer == to && chatScr.visibility == View.VISIBLE) refreshChat()
                } else {
                    D2Log.add("CHAT", "chat-ack TANPA pesan pending yang cocok (diabaikan)")
                }
            }
            "chat-read" -> {
                // Peer membuka percakapan → semua pesan saya ke dia yang
                // sudah sampai (✓/✓✓) jadi ✓✓ BIRU.
                val from = m.optString("from")
                D2Log.add("CHAT", "chat-read dari @" + from + " → centang jadi biru")
                val conv = conversations[from]
                var changed = false
                conv?.msgs?.forEach { if (it.mine && (it.status == 1 || it.status == 2)) { it.status = 4; changed = true } }
                if (changed) {
                    saveConvs()
                    convAdapter.notifyDataSetChanged()
                    if (currentPeer == from && chatScr.visibility == View.VISIBLE) refreshChat()
                }
            }
            "user-exists-result" -> {
                // v0.3.19: nama profil target ikut dicatat (buat
                // tampilan + nama bawaan pas disimpan jadi kontak).
                val canon0 = m.optString("username")
                if (canon0.isNotEmpty())
                    rememberProfileName(canon0, m.optString("name", "").ifEmpty { null })
                // v0.3.19: jalur BUKU TELEPON — cuma user terdaftar
                // yang boleh disimpan; yang belum terdaftar →
                // persis "User belum terdaftar", simpan dibatalkan.
                val contactWant = pendingContactCheck
                if (contactWant != null) {
                    pendingContactCheck = null
                    if (!m.optBoolean("exists")) {
                        AlertDialog.Builder(dlgCtx())
                            .setTitle("Tidak bisa disimpan")
                            .setMessage("User belum terdaftar")
                            .setPositiveButton("OK", null)
                            .show()
                    } else {
                        val canonical = canon0.ifEmpty { m.optString("to") }
                        if (canonical.isNotEmpty()) promptSaveContactName(canonical)
                    }
                } else {
                    val want = pendingNewChat
                    pendingNewChat = null
                    if (!m.optBoolean("exists")) {
                        val name = if (m.optString("to").isNotEmpty()) m.optString("to") else (want ?: "")
                        AlertDialog.Builder(dlgCtx())
                            .setTitle("Tidak ditemukan")
                            .setMessage("Nama @" + name + " belum terdaftar")
                            .setPositiveButton("OK", null)
                            .show()
                    } else {
                        val canonical = canon0.ifEmpty { m.optString("to") }
                        if (canonical.isNotEmpty()) openChat(canonical)
                    }
                }
            }
            "call-offer" -> {
                val from = m.optString("from")
                val payload = m.optJSONObject("payload")
                D2Log.add("CALL", "call-offer sampai di activity dari @" + from +
                    " mode=" + (payload?.optString("mode", "voice") ?: "voice"))
                // v0.3.4: offer restart (renegosiasi ICE di tengah
                // panggilan) BUKAN panggilan baru — yang menangani
                // socket media di halaman call, bukan UI incoming.
                if (payload?.optBoolean("restart", false) == true) {
                    D2Log.add("CALL", "offer RESTART — diabaikan activity (ditangani halaman call)")
                    return
                }
                if (callOverlay.visibility == View.VISIBLE) { D2Log.add("CALL", "diabaikan: lagi di layar panggilan"); return }
                if (incomingScr.visibility == View.VISIBLE) { D2Log.add("CALL", "diabaikan: sudah ada panggilan masuk lain"); return }
                incomingFrom = from
                incomingMode = payload?.optString("mode", "voice") ?: "voice"
                incomingOfferJson = payload?.toString()
                showIncoming(from, incomingMode)
            }
            "call-ok" -> {
                cancelCallWatchdog()
                val to = m.optString("to")
                val modeReceipt = m.optString("mode", "voice")
                val pending = pendingCallTo
                D2Log.add("CALL", "call-ok DITERIMA: to=@" + to + " mode=" + modeReceipt +
                    " (pendingCallTo=" + (pending ?: "null") + ")")
                if (pending != null) {
                    val mode = pendingCallMode
                    pendingCallTo = null
                    proceedCall(if (to.isNotEmpty()) to else pending, mode)
                } else if (to.isNotEmpty()) {
                    // v0.3.1: call-ok dengan pendingCallTo kosong DIBUANG
                    // diam-diam (kasus activity dibuat ulang di antara
                    // ketuk 📞 dan receipt) — layar panggilan tidak
                    // pernah terbuka dan tidak ada satu pun kabar.
                    // Sekarang: receipt server membawa to+mode sendiri,
                    // jadi tetap lanjut dari datanya.
                    D2Log.add("CALL", "pendingCallTo kosong — tetap lanjut dari data receipt server")
                    proceedCall(to, modeReceipt)
                } else {
                    D2Log.add("CALL", "call-ok tanpa tujuan — tidak bisa lanjut")
                    toast("Gagal membuka layar panggilan")
                }
            }
            "call-failed" -> {
                cancelCallWatchdog()
                val to = m.optString("to")
                val reason = m.optString("reason")
                D2Log.add("CALL", "call-failed DITERIMA: to=@" + to + " reason=" + reason)
                pendingCallTo = null
                val msgText = when (reason) {
                    "not_registered" -> "Nama @" + to + " belum terdaftar"
                    "offline" -> "@" + to + " sedang tidak online"
                    else -> "Panggilan ke @" + to + " gagal"
                }
                AlertDialog.Builder(dlgCtx())
                    .setTitle("Panggilan gagal")
                    .setMessage(msgText)
                    .setPositiveButton("OK", null)
                    .show()
            }
            "ringing" -> { /* status "Berdering…" ditampilkan halaman call (socket media) */ }
            "hangup" -> {
                val from = m.optString("from")
                // v0.3.9: hangup dari AKUN SENDIRI (artefak Hub pas
                // socket utama sendiri putus/diganti) diabaikan TOTAL
                // di sini juga — jangan andalkan callPeer != from
                // secara kebetulan. Halaman call sudah mengabaikannya
                // di socket media; ini menutup jalur socket utama.
                if (!myName.isNullOrEmpty() && from.equals(myName, ignoreCase = true)) {
                    D2Log.add("CALL", "hangup DARI AKUN SENDIRI diabaikan di activity (socket utama sendiri yang barusan diganti)")
                    return
                }
                if (incomingScr.visibility == View.VISIBLE && incomingFrom == from) {
                    hideIncoming()
                    toast("Panggilan dari @" + from + " dibatalkan")
                }
                if (callOverlay.visibility == View.VISIBLE && callPeer == from) {
                    D2Log.add("CALL", "hangup dari @" + from + " di socket utama — layar panggilan ditutup")
                    closeCall()
                }
            }
            "notice" -> {
                val err = m.optString("error", "")
                if (err.isNotEmpty()) {
                    toast("⚠️ " + err)
                    if (err.contains("tempat lain")) doLogout()
                }
            }
            "error" -> {
                val err = m.optString("error", "")
                if (err.isNotEmpty()) toast("⚠️ " + err)
            }
            "pong" -> { /* heartbeat ok */ }
        }
    }

    private fun doLogout() {
        loggedOut = true
        authed = false
        connecting = false
        pendingAfterAuth = null
        prefs.edit().remove("token").apply()
        ChatService.instance?.disconnectAndStop()
        if (svcBound) {
            try { unbindService(svcConn) } catch (e: Exception) { /* abaikan */ }
            svcBound = false; svc = null
        }
        hideIncoming()
        closeCall()
        showOnly(connectScr)
        connStatus.text = "Sudah logout."
    }

    // ---------- panggilan masuk (layar penuh gaya WA) ----------
    private fun showIncoming(from: String, mode: String) {
        D2Log.add("CALL", "layar panggilan masuk DITAMPILKAN (@${from}, mode=" + mode + ") + kirim ringing")
        // Layar dering sudah tampil di dalam aplikasi → notifikasi
        // dering dari service tidak diperlukan lagi.
        ChatService.instance?.cancelRinging()
        // v0.3.13: ringtone meow bunyi selama layar dering tampil.
        // Idempoten: kalau deringnya mulai dari jalur background,
        // loop service yang sama sudah jalan dan tidak di-restart.
        ChatService.instance?.startRingtone()
        incAvatar.text = from.firstOrNull()?.uppercaseChar()?.toString() ?: "?"
        // v0.3.19: nama tampilan penelpon; @username jadi keterangan
        // kecil di baris jenis panggilan (kalau namanya beda).
        val dn = displayNameOf(from)
        incName.text = dn
        incKind.text = (if (mode == "video") "Panggilan video d2cat" else "Panggilan suara d2cat") +
            if (dn != from) " • @" + from else ""
        incomingScr.visibility = View.VISIBLE
        incomingScr.bringToFront()
        // UI panggilan masuk sudah tampil → kabari penelpon: berdering
        sendWs(JSONObject().put("type", "ringing").put("to", from).toString())
    }

    private fun hideIncoming() {
        incomingScr.visibility = View.GONE
        incomingFrom = null; incomingOfferJson = null
        // v0.3.13: layar dering hilang (diterima/ditolak/penelpon
        // menutup/logout) → ringtone meow berhenti.
        ChatService.instance?.stopRingtone()
    }

    private fun acceptIncoming() {
        val from = incomingFrom ?: return
        val mode = incomingMode
        val offerJson = incomingOfferJson
        D2Log.add("CALL", "panggilan dari @" + from + " DITERIMA (mode=" + mode + ")")
        hideIncoming()
        ensureCallPermissions(mode == "video") {
            incomingOfferJson = offerJson
            openCall(from, mode, "answerer")
        }
    }

    private fun declineIncoming() {
        val from = incomingFrom ?: return
        D2Log.add("CALL", "panggilan dari @" + from + " DITOLAK")
        sendWs(JSONObject().put("type", "hangup").put("to", from)
            .put("payload", JSONObject().put("reason", "rejected")).toString())
        hideIncoming()
    }

    // ---------- chat ----------
    // Normalisasi di klien juga (server tetap menormalisasi ulang):
    // "@Ddfathu2", " DDFATHU2 " → "Ddfathu2".
    private fun cleanName(s: String): String = s.trim().trimStart('@').trim()

    private fun startNewChat() {
        val name = cleanName(fNewChat.text.toString())
        if (name.isEmpty()) { toast("Ketik username dulu"); return }
        if (name.equals(myName, ignoreCase = true)) { toast("Itu username kamu sendiri"); return }
        pendingNewChat = name
        ensureConnected {
            sendWs(JSONObject().put("type", "user-exists").put("to", name).toString())
        }
    }

    private fun openChat(peer: String) {
        currentPeer = peer
        // v0.3.13: percakapan dibuka → notifikasi pesannya bersih.
        ChatService.instance?.cancelMsgNotification(peer)
        // v0.3.19: header = nama tampilan + subjudul @username.
        refreshChatHeader()
        convOf(peer).unread = 0
        convOf(peer).missed = 0
        saveConvs()
        convAdapter.notifyDataSetChanged()
        refreshChat()
        showOnly(chatScr)
        // Kabari pengirim: percakapan ini sudah kubuka → centang
        // pesan-pesannya jadi biru ✓✓ (server me-relay chat-read).
        val sent = sendWs(JSONObject().put("type", "chat-read").put("to", peer).toString())
        D2Log.add("CHAT", "chat-read dikirim ke @" + peer + " (percakapan dibuka, terkirim=" + sent + ")")
    }
    private fun refreshChat() {
        msgAdapter.notifyDataSetChanged()
        val n = msgAdapter.count
        if (n > 0) chatList.setSelection(n - 1)
    }
    private fun sendChat() {
        val peer = currentPeer ?: return
        val body = fMsg.text.toString().trim()
        if (body.isEmpty()) return
        fMsg.setText("")
        // Tampilkan langsung lokal (optimistic, status 🕐), lalu
        // serahkan ke ChatService lewat dispatchChat: service yang
        // memiliki antrean keluar — frame dikirim sekarang kalau
        // socket sehat, diantrekan + di-flush pas auth-ok berikutnya
        // kalau socket lagi mati. Nasib akhirnya diputuskan chat-ack
        // server (✓/✓✓/error) atau timer 15 dtk (→ ⚠️ Gagal).
        val id = "m" + System.currentTimeMillis().toString(36) + "-" + (++msgCounter)
        val msg = addMsg(peer, true, body, System.currentTimeMillis(), id)
        dispatchChat(peer, msg)
    }

    // ---------- kirim lampiran (v0.3.5, dua tombol v0.3.6) ----------
    // 📎 File: picker sistem buat SEMUA jenis file (*​/*): dokumen,
    // arsip, APK, dan juga foto/video. 📷 Foto: picker khusus visual
    // (galeri) — type image/* + EXTRA_MIME_TYPES image+video.
    // Foto/video dari tombol MANA PUN lewat pratinjau + keterangan
    // dulu (v0.3.6); file umum langsung dikirim seperti v0.3.5.
    private fun pickMedia() {
        if (currentPeer == null) return
        try {
            val it = Intent(Intent.ACTION_GET_CONTENT)
            it.type = "*/*"
            it.addCategory(Intent.CATEGORY_OPENABLE)
            startActivityForResult(Intent.createChooser(it, "Kirim file"), REQ_PICK)
        } catch (e: Exception) { toast("Picker tidak tersedia") }
    }

    private fun pickVisual() {
        if (currentPeer == null) return
        try {
            val it = Intent(Intent.ACTION_GET_CONTENT)
            it.type = "image/*"
            it.putExtra(Intent.EXTRA_MIME_TYPES, arrayOf("image/*", "video/*"))
            it.addCategory(Intent.CATEGORY_OPENABLE)
            startActivityForResult(Intent.createChooser(it, "Kirim foto / video"), REQ_PICK_VISUAL)
        } catch (e: Exception) { toast("Picker tidak tersedia") }
    }

    override fun onActivityResult(requestCode: Int, resultCode: Int, data: Intent?) {
        super.onActivityResult(requestCode, resultCode, data)
        if ((requestCode != REQ_PICK && requestCode != REQ_PICK_VISUAL) ||
            resultCode != Activity.RESULT_OK) return
        val uri = data?.data ?: return
        val peer = currentPeer ?: return
        var name = "file"; var size = 0L
        try {
            contentResolver.query(uri, null, null, null, null)?.use { c ->
                if (c.moveToFirst()) {
                    val ni = c.getColumnIndex(OpenableColumns.DISPLAY_NAME)
                    if (ni >= 0) name = c.getString(ni) ?: name
                    val si = c.getColumnIndex(OpenableColumns.SIZE)
                    if (si >= 0) size = c.getLong(si)
                }
            }
        } catch (e: Exception) { /* nama/ukuran cadangan */ }
        val mime = contentResolver.getType(uri) ?: "application/octet-stream"
        if (size > 16 * 1024 * 1024) { toast("File kegedean (maks 16 MB)"); return }
        val kind = when {
            mime.startsWith("image/") -> "image"
            mime.startsWith("video/") -> "video"
            else -> "file"
        }
        D2Log.add("CHAT", "lampiran dipilih: " + name + " (" + mime + ", " + size + "B) kind=" + kind +
            " via " + if (requestCode == REQ_PICK_VISUAL) "📷" else "📎")
        if (kind == "image" || kind == "video") {
            // Foto/video: JANGAN langsung kirim — pratinjau +
            // keterangan dulu (v0.3.6). Pick disimpan di field cap*.
            capPeer = peer; capUri = uri.toString(); capKind = kind
            capMime = mime; capName = name; capSize = size
            showCapPreview()
            return
        }
        val id = "m" + System.currentTimeMillis().toString(36) + "-" + (++msgCounter)
        val msg = addMsg(peer, true, "", System.currentTimeMillis(), id,
            mediaKind = kind, mediaMime = mime, mediaName = name, mediaSize = size,
            localUri = uri.toString())
        msg.uploadPct = 0
        if (currentPeer == peer && chatScr.visibility == View.VISIBLE) refreshChat()
        uploadMediaFile(peer, msg)
    }

    // Tampilkan pratinjau foto/video + kolom keterangan. Pratinjau
    // gambar dari URI lokal; video diputar pelan di VideoView (atau
    // tile 🎬 kalau URI-nya tidak bisa diputar).
    private fun showCapPreview() {
        fCap.setText("")
        if (capKind == "image") {
            capVideo.visibility = View.GONE; capTile.visibility = View.GONE
            capImg.visibility = View.VISIBLE
            try { capImg.setImageURI(Uri.parse(capUri)) } catch (e: Exception) { /* tile kosong */ }
        } else {
            capImg.visibility = View.GONE
            capTile.visibility = View.GONE
            capVideo.visibility = View.VISIBLE
            try {
                capVideo.setVideoURI(Uri.parse(capUri))
                capVideo.setOnPreparedListener { mp ->
                    mp.isLooping = true; mp.setVolume(0f, 0f); capVideo.start()
                }
            } catch (e: Exception) {
                capVideo.visibility = View.GONE
                capTile.text = "🎬 Video\n" + capName
                capTile.visibility = View.VISIBLE
            }
        }
        capScr.visibility = View.VISIBLE
    }

    private fun hideCapPreview() {
        try { capVideo.stopPlayback() } catch (e: Exception) { /* abaikan */ }
        capScr.visibility = View.GONE
        capPeer = ""; capUri = ""; capKind = ""; capMime = ""; capName = ""; capSize = 0
    }

    // Kirim di pratinjau ditekan: buat bubble media dengan body =
    // keterangan, lalu jalur upload yang sama persis seperti
    // lampiran biasa (frame chat dikirim sesudah upload selesai,
    // membawa body keterangan + objek media).
    private fun sendCaptionedMedia() {
        if (capUri.isEmpty() || capPeer.isEmpty()) { hideCapPreview(); return }
        val peer = capPeer
        val caption = fCap.text.toString().trim()
        val id = "m" + System.currentTimeMillis().toString(36) + "-" + (++msgCounter)
        val msg = addMsg(peer, true, caption, System.currentTimeMillis(), id,
            mediaKind = capKind, mediaMime = capMime, mediaName = capName,
            mediaSize = capSize, localUri = capUri)
        msg.uploadPct = 0
        hideCapPreview()
        if (currentPeer == peer && chatScr.visibility == View.VISIBLE) refreshChat()
        D2Log.add("CHAT", "kirim media + keterangan: \"" + caption.take(30) + "\" kind=" + msg.mediaKind)
        uploadMediaFile(peer, msg)
    }

    // Upload file ke server (POST /api/upload, Bearer token sesi).
    // Frame chat BARU dikirim sesudah server memberi id — jadi peer
    // yang lagi offline tetap menerima media utuh dari antrean
    // server, persis pesan teks. Progres tampil di bubble (🕐 %).
    private fun uploadMediaFile(peer: String, msg: Msg) {
        val uriStr = msg.localUri
        if (uriStr.isEmpty()) {
            msg.status = 3; saveConvs()
            if (currentPeer == peer && chatScr.visibility == View.VISIBLE) refreshChat()
            return
        }
        msg.uploadPct = 0
        thread {
            try {
                val bytes = contentResolver.openInputStream(Uri.parse(uriStr))?.use { it.readBytes() }
                    ?: throw IOException("file tidak bisa dibaca")
                if (bytes.size > 16 * 1024 * 1024) throw IOException("File kegedean (maks 16 MB)")
                msg.mediaSize = bytes.size.toLong()
                val conn = URL(serverBase.trimEnd('/') + "/api/upload")
                    .openConnection() as HttpURLConnection
                conn.requestMethod = "POST"
                conn.doOutput = true
                conn.setRequestProperty("Authorization", "Bearer " + (prefs.getString("token", "") ?: ""))
                conn.setRequestProperty("Content-Type", msg.mediaMime.ifEmpty { "application/octet-stream" })
                conn.setRequestProperty("X-Media-Kind", msg.mediaKind)
                conn.setRequestProperty("X-File-Name", URLEncoder.encode(msg.mediaName, "UTF-8"))
                conn.connectTimeout = 15000; conn.readTimeout = 120000
                conn.setFixedLengthStreamingMode(bytes.size)
                conn.outputStream.use { out ->
                    var off = 0
                    while (off < bytes.size) {
                        val n = minOf(65536, bytes.size - off)
                        out.write(bytes, off, n); off += n
                        val pct = if (bytes.isEmpty()) 100 else (off * 100L / bytes.size).toInt()
                        if (pct != msg.uploadPct && pct < 100) {
                            msg.uploadPct = pct
                            runOnUiThread {
                                if (currentPeer == peer && chatScr.visibility == View.VISIBLE)
                                    msgAdapter.notifyDataSetChanged()
                            }
                        }
                    }
                }
                val code = conn.responseCode
                val text = (if (code in 200..299) conn.inputStream else conn.errorStream)
                    ?.bufferedReader()?.readText() ?: ""
                if (code !in 200..299) throw IOException("server menolak upload (HTTP " + code + ")")
                val d = JSONObject(text)
                if (!d.optBoolean("ok")) throw IOException(d.optString("error", "upload gagal"))
                msg.mediaId = d.optString("id")
                msg.mediaKind = d.optString("kind", msg.mediaKind)
                msg.mediaMime = d.optString("mime", msg.mediaMime)
                msg.mediaSize = d.optLong("size", bytes.size.toLong())
                msg.uploadPct = -1
                // Tanam salinan lokal: bubble langsung tampil, dan
                // foto/video sendiri juga masuk galeri HP.
                try {
                    val cf = mediaCacheFile(msg)
                    if (!cf.exists()) cf.writeBytes(bytes)
                    if (msg.mediaKind == "image" || msg.mediaKind == "video") saveToGallery(cf, msg)
                } catch (e: Exception) { /* abaikan */ }
                D2Log.add("CHAT", "upload selesai id=" + msg.mediaId + " kind=" + msg.mediaKind +
                    " " + msg.mediaSize + "B → kirim frame chat")
                runOnUiThread {
                    saveConvs()
                    if (currentPeer == peer && chatScr.visibility == View.VISIBLE) refreshChat()
                    dispatchChat(peer, msg)
                }
            } catch (e: Exception) {
                D2Log.add("CHAT", "upload GAGAL: " + (e.message ?: e.javaClass.simpleName))
                msg.uploadPct = -1
                runOnUiThread {
                    msg.status = 3
                    saveConvs()
                    convAdapter.notifyDataSetChanged()
                    if (currentPeer == peer && chatScr.visibility == View.VISIBLE) refreshChat()
                    toast("Upload gagal: " + (e.message ?: "?"))
                }
            }
        }
    }

    // Kirim (atau kirim ulang) satu pesan keluar + pasang timer ack.
    // Dipakai sendChat dan ketuk-ulang bubble ⚠️ Gagal — id pesan
    // dipertahankan pas kirim ulang biar ack-nya tetap bisa dicocokkan.
    private fun dispatchChat(peer: String, msg: Msg) {
        // v0.3.7: pesan yang sudah dihapus TIDAK boleh terkirim lagi
        // (mis. upload yang selesai sesudah user menghapus, atau
        // ketuk-ulang bubble) — kalau tidak, teksnya hidup lagi di
        // peer padahal di sini sudah jadi placeholder.
        if (msg.deleted) return
        if (msg.id.isEmpty()) {
            msg.id = "m" + System.currentTimeMillis().toString(36) + "-" + (++msgCounter)
        }
        val frame = JSONObject().put("type", "chat").put("to", peer)
            .put("body", msg.body).put("id", msg.id)
        // v0.3.5: pesan media membawa objek media — server me-rute,
        // mengantre (offline), dan meng-ack-nya persis chat teks.
        if (msg.mediaId.isNotEmpty()) {
            frame.put("media", JSONObject()
                .put("id", msg.mediaId).put("kind", msg.mediaKind)
                .put("mime", msg.mediaMime).put("size", msg.mediaSize)
                .put("name", msg.mediaName))
        }
        val payload = frame.toString()
        val handed = sendWs(payload)
        D2Log.add("CHAT", "kirim ke @" + peer + " id=" + msg.id +
            " → diserahkan ke service=" + handed + " (\"" + msg.body.take(30) + "\")")
        if (!handed) {
            msg.status = 3
            saveConvs()
            convAdapter.notifyDataSetChanged()
            if (currentPeer == peer && chatScr.visibility == View.VISIBLE) refreshChat()
            toast("Pesan gagal terkirim — belum ada koneksi akun")
            return
        }
        msg.status = 0
        saveConvs()
        convAdapter.notifyDataSetChanged()
        if (currentPeer == peer && chatScr.visibility == View.VISIBLE) refreshChat()
        // Timer ack TIDAK dipasang di sini: frame-nya mungkin masih
        // mengantre di outbox service (socket lagi mati) dan belum
        // pernah tertulis sama sekali. Timer mulai pas service
        // melaporkan frame ini TERTULIS ke socket (onChatWritten) —
        // selama masih mengantre, statusnya tetap 🕐.
    }

    // Dipanggil service (lewat uiWriteSink) pas frame chat dengan id
    // ini benar-benar tertulis ke socket — barusan, atau barusan
    // di-flush dari antrean. Di sinilah jam 15 dtk menuju ⚠️ mulai
    // berdetak. Kirim-ulang pesan yang id-nya ternyata masih
    // tertulis-belum-diack di service juga memicu ini lagi (service
    // men-dedupe frame-nya; sinyal tulis ini = pasang ulang timer).
    private fun onChatWritten(id: String) {
        if (id.isEmpty()) return
        for ((peer, conv) in conversations) {
            val msg = conv.msgs.lastOrNull { it.mine && it.id == id } ?: continue
            if (msg.status == 0) {
                D2Log.add("CHAT", "frame id=" + id + " TERTULIS ke socket → timer ack 15 dtk mulai")
                armAckTimer(peer, msg)
            }
            return
        }
    }

    // 15 detik TERTULIS tanpa chat-ack = pesan ditandai ⚠️ Gagal
    // (bisa dikirim ulang dengan ketukan). Ack yang datang
    // membatalkan timer ini.
    private fun armAckTimer(peer: String, msg: Msg) {
        cancelAckTimer(msg.id)
        val r = Runnable {
            ackTimers.remove(msg.id)
            if (msg.status == 0) {
                msg.status = 3
                D2Log.add("CHAT", "15 dtk TANPA ack buat id=" + msg.id + " ke @" + peer + " → ditandai ⚠️ Gagal")
                saveConvs()
                convAdapter.notifyDataSetChanged()
                if (currentPeer == peer && chatScr.visibility == View.VISIBLE) refreshChat()
            }
        }
        ackTimers[msg.id] = r
        ui.postDelayed(r, 15000)
    }
    private fun cancelAckTimer(id: String) {
        val r = ackTimers.remove(id) ?: return
        ui.removeCallbacks(r)
    }

    // ---------- aksi pesan: Salin / Hapus / Edit (v0.3.7) ----------
    // Menu tekan-lama ala WA. Hapus pesan SENDIRI = "untuk semua
    // orang": lokal jadi placeholder "🚫 Kamu menghapus pesan ini"
    // + relay chat-delete (peer menampilkannya sebagai "🚫 Pesan
    // ini telah dihapus"; server juga membuang/mengedit salinan
    // yang masih mengantre offline). Hapus pesan PEER = cuma
    // hilang dari HP ini (WA "hapus untuk saya"), tanpa relay.
    // Edit cuma pesan sendiri, boleh di status centang apa pun.
    private fun showMsgMenu(peer: String, msg: Msg) {
        val items = mutableListOf<String>()
        items.add("Salin")
        if (msg.mine) items.add("Edit")
        items.add("Hapus")
        AlertDialog.Builder(dlgCtx())
            .setItems(items.toTypedArray()) { _, which ->
                when (items[which]) {
                    "Salin" -> copyMsg(msg)
                    "Edit" -> editMsg(peer, msg)
                    "Hapus" -> deleteMsg(peer, msg)
                }
            }
            .show()
    }

    private fun copyMsg(msg: Msg) {
        // Teks pesan; buat media = keterangannya; media polos tanpa
        // keterangan → nama berkasnya.
        val text = when {
            msg.body.isNotEmpty() -> msg.body
            msg.mediaKind.isNotEmpty() -> msg.mediaName.ifEmpty {
                when (msg.mediaKind) { "image" -> "Foto"; "video" -> "Video"; else -> "File" }
            }
            else -> ""
        }
        val cm = getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
        cm.setPrimaryClip(ClipData.newPlainText("d2cat", text))
        toast("Disalin")
    }

    private fun deleteMsg(peer: String, msg: Msg) {
        if (msg.mine) {
            cancelAckTimer(msg.id)
            msg.deleted = true
            msg.body = ""
            msg.mediaId = ""; msg.mediaKind = ""; msg.mediaMime = ""
            msg.mediaName = ""; msg.mediaSize = 0
            saveConvs()
            convAdapter.notifyDataSetChanged()
            if (currentPeer == peer && chatScr.visibility == View.VISIBLE) refreshChat()
            if (msg.id.isNotEmpty()) {
                val handed = sendWs(JSONObject().put("type", "chat-delete")
                    .put("to", peer).put("id", msg.id).toString())
                D2Log.add("CHAT", "chat-delete id=" + msg.id + " ke @" + peer + " diserahkan=" + handed)
            }
            toast("Pesan dihapus")
        } else {
            conversations[peer]?.msgs?.remove(msg)
            saveConvs()
            rebuildConvOrder()
            convAdapter.notifyDataSetChanged()
            if (currentPeer == peer && chatScr.visibility == View.VISIBLE) refreshChat()
            toast("Pesan dihapus dari HP ini")
        }
    }

    private fun editMsg(peer: String, msg: Msg) {
        val input = EditText(this)
        input.setText(msg.body)
        input.setSelection(msg.body.length)
        input.setTextColor(WA_TEXT)
        input.setHintTextColor(WA_MUTED)
        AlertDialog.Builder(dlgCtx())
            .setTitle("Edit pesan")
            .setView(input)
            .setPositiveButton("Simpan") { _, _ ->
                val nv = input.text.toString()
                if (nv.isBlank() || nv == msg.body) return@setPositiveButton
                msg.body = nv
                msg.edited = true
                saveConvs()
                convAdapter.notifyDataSetChanged()
                if (currentPeer == peer && chatScr.visibility == View.VISIBLE) refreshChat()
                if (msg.id.isNotEmpty()) {
                    val handed = sendWs(JSONObject().put("type", "chat-edit")
                        .put("to", peer).put("id", msg.id).put("body", nv).toString())
                    D2Log.add("CHAT", "chat-edit id=" + msg.id + " ke @" + peer + " diserahkan=" + handed)
                }
            }
            .setNegativeButton("Batal", null)
            .show()
    }

    // ---------- panggilan ----------
    private fun dialCall(mode: String) {
        val target = cleanName(fDial.text.toString())
        if (target.isEmpty()) { toast("Ketik username dulu"); return }
        initiateCall(target, mode)
    }

    // Pra-cek ke server dulu (call-start): server yang membedakan
    // belum terdaftar vs offline vs online. Kalau online → call-ok
    // balik dan panggilan WebRTC baru dimulai (proceedCall).
    private fun initiateCall(target: String, mode: String) {
        // v0.3.10: BLOKIR nelpon diri sendiri. Log HP 2026-12-09
        // 10:39: user menelpon username-nya sendiri (@Ddfathu2 dari
        // @Ddfathu2) — offer-nya memantul balik ke service + halaman
        // call-nya sendiri dan terbaca sebagai "restart" palsu.
        // Bandingkan sesudah normalisasi (trim + buang @ + abaikan
        // kapital), sama seperti normalisasi alamat lain.
        val me = myName
        if (!me.isNullOrEmpty() && cleanName(target).equals(cleanName(me), ignoreCase = true)) {
            toast("Nggak bisa nelpon diri sendiri")
            D2Log.add("CALL", "initiateCall DIBLOKIR: target @" + target + " adalah akun sendiri (@" + me + ")")
            return
        }
        pendingCallTo = target
        pendingCallMode = mode
        toast("Memanggil @" + target + "…")
        D2Log.add("CALL", "initiateCall → @" + target + " mode=" + mode + " (socketReady=" + socketReady() + ")")
        // Watchdog dipasang SEKARANG, dari ketukan — bukan sesudah
        // call-start terkirim. v0.3.2 memasangnya di dalam aksi
        // ensureConnected: kalau aksi itu ke-parkir (socket lagi
        // reconnect) atau frame call-start cuma MENGANTRE di outbox
        // service, tidak ada watchdog yang berdetak dan UI menggantung
        // di "Memanggil…" selamanya tanpa satu pun kabar. Sekarang
        // ketiga kasus (ke-parkir / mengantre / tertulis ke socket
        // mati) sama-sama berakhir dengan toast + log yang jelas.
        armCallWatchdog(target)
        // socket mati (habis background) → sambung ulang dulu, baru pra-cek
        ensureConnected {
            val sent = sendWs(JSONObject().put("type", "call-start").put("to", target).put("mode", mode).toString())
            D2Log.add("CALL", "call-start diserahkan ke service=" + sent + " (target @" + target + ")")
            if (!sent) {
                // v0.3.1 MATI DIAM-DIAM persis di sini: hasil sendWs
                // dibuang, toast "Memanggil…" menggantung selamanya.
                cancelCallWatchdog()
                pendingCallTo = null
                toast("Gagal memulai panggilan — belum ada koneksi akun")
                D2Log.add("CALL", "call-start GAGAL total: tidak ada service/sesi — dibatalkan keras")
                return@ensureConnected
            }
        }
    }

    // 10 detik sesudah KETUKAN panggil tanpa call-ok/call-failed
    // → nyatakan keras-keras, jangan menggantung di "Memanggil…".
    // Sengaja dihitung dari ketukan: call-start yang ke-parkir di
    // ensureConnected, mengantre di outbox, atau tertulis ke socket
    // zombie semuanya harus ketahuan watchdog ini.
    private fun armCallWatchdog(target: String) {
        cancelCallWatchdog()
        val r = Runnable {
            callWatchdog = null
            if (pendingCallTo != null && callOverlay.visibility != View.VISIBLE) {
                pendingCallTo = null
                D2Log.add("CALL", "⏰ 10 dtk TANPA call-ok/call-failed buat @" + target + " → menyerah")
                toast("Tidak ada jawaban dari server — panggilan ke @" + target + " dibatalkan")
            }
        }
        callWatchdog = r
        ui.postDelayed(r, 10000)
    }
    private fun cancelCallWatchdog() {
        val r = callWatchdog ?: return
        callWatchdog = null
        ui.removeCallbacks(r)
    }

    private fun proceedCall(peer: String, mode: String) {
        D2Log.add("CALL", "proceedCall @${peer} mode=" + mode + " → cek izin mic/kamera")
        ensureCallPermissions(mode == "video") {
            incomingOfferJson = null
            openCall(peer, mode, "caller")
        }
    }

    private fun ensureCallPermissions(video: Boolean, action: () -> Unit) {
        val need = mutableListOf<String>()
        if (checkSelfPermission(android.Manifest.permission.RECORD_AUDIO) != PackageManager.PERMISSION_GRANTED)
            need.add(android.Manifest.permission.RECORD_AUDIO)
        if (video && checkSelfPermission(android.Manifest.permission.CAMERA) != PackageManager.PERMISSION_GRANTED)
            need.add(android.Manifest.permission.CAMERA)
        if (need.isEmpty()) {
            D2Log.add("CALL", "izin mic/kamera sudah lengkap")
            action(); return
        }
        D2Log.add("CALL", "minta izin: " + need.joinToString(","))
        pendingPermAction = action
        requestPermissions(need.toTypedArray(), REQ_PERM)
    }

    override fun onRequestPermissionsResult(requestCode: Int, permissions: Array<out String>, grantResults: IntArray) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults)
        if (requestCode == REQ_PERM) {
            val okAll = grantResults.isNotEmpty() && grantResults.all { it == PackageManager.PERMISSION_GRANTED }
            D2Log.add("CALL", "hasil izin panggilan: " + if (okAll) "DIBERIKAN" else "DITOLAK/kosong")
            val act = pendingPermAction; pendingPermAction = null
            if (okAll) act?.invoke() else toast("Izin mic/kamera ditolak — panggilan batal")
        }
    }

    private fun audioManager(): AudioManager =
        getSystemService(Context.AUDIO_SERVICE) as AudioManager

    // v0.3.10: AUDIO FOCUS — potongan standar yang selama ini
    // HILANG. openCall lama cuma memasang MODE_IN_COMMUNICATION;
    // tanpa memegang audio focus (AUDIOFOCUS_GAIN_TRANSIENT +
    // USAGE_VOICE_COMMUNICATION), WebView di banyak HP bisa merekam/
    // memutar dalam keadaan ter-duck atau rute yang salah. Catatan
    // jujur: uji HP user 2026-12-09 11:25 membebaskan pipa audio
    // sebagai penyebab UTAMA bisu-relay (relay OFF = ada suara di
    // perangkat yang sama) — ini higienitas standar, bukan vonis.
    private var callFocusRequest: android.media.AudioFocusRequest? = null
    private var audioFocusHeld = false
    // v0.3.13: keadaan speaker TERAKHIR yang diminta halaman call
    // (lewat D2cat.setSpeaker — termasuk set awal pas halaman
    // dimuat: video=ON, voice=OFF). Disimpan di sini biar bisa
    // diterapkan ULANG pas panggilan connected
    // (refreshAudioRoutingOnConnected) tanpa halaman harus tahu.
    private var speakerState = false
    private fun requestCallAudioFocus() {
        try {
            val am = audioManager()
            val res: Int
            if (Build.VERSION.SDK_INT >= 26) {
                val req = android.media.AudioFocusRequest.Builder(AudioManager.AUDIOFOCUS_GAIN_TRANSIENT)
                    .setAudioAttributes(
                        AudioAttributes.Builder()
                            .setUsage(AudioAttributes.USAGE_VOICE_COMMUNICATION)
                            .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
                            .build()
                    )
                    .setOnAudioFocusChangeListener { }
                    .build()
                callFocusRequest = req
                res = am.requestAudioFocus(req)
            } else {
                @Suppress("DEPRECATION")
                res = am.requestAudioFocus(null, AudioManager.STREAM_VOICE_CALL, AudioManager.AUDIOFOCUS_GAIN_TRANSIENT)
            }
            audioFocusHeld = res == AudioManager.AUDIOFOCUS_REQUEST_GRANTED
            D2Log.add("CALL", "audio focus: " + if (audioFocusHeld) "DIDAPAT" else "TIDAK didapat (res=" + res + ")")
        } catch (e: Exception) {
            D2Log.add("CALL", "audio focus GAGAL diminta: " + (e.message ?: e.javaClass.simpleName))
        }
    }
    private fun abandonCallAudioFocus() {
        if (!audioFocusHeld && callFocusRequest == null) return
        try {
            val am = audioManager()
            if (Build.VERSION.SDK_INT >= 26) {
                val req = callFocusRequest
                if (req != null) am.abandonAudioFocusRequest(req)
            } else {
                @Suppress("DEPRECATION")
                am.abandonAudioFocus(null)
            }
            D2Log.add("CALL", "audio focus dilepas")
        } catch (e: Exception) { /* abaikan */ }
        audioFocusHeld = false
        callFocusRequest = null
    }

    // Dipanggil halaman call lewat bridge: speaker on/off beneran
    // (AudioManager), plus mode komunikasi selama panggilan.
    private fun setSpeakerInternal(on: Boolean) {
        speakerState = on
        try {
            val am = audioManager()
            am.mode = AudioManager.MODE_IN_COMMUNICATION
            @Suppress("DEPRECATION")
            am.isSpeakerphoneOn = on
        } catch (e: Exception) { /* abaikan */ }
    }

    // v0.3.13: halaman call memberi sinyal connectionState
    // "connected" lewat bridge (CallBridge.connected) — terapkan
    // ULANG keadaan speaker saat ini persis di momen itu. Bukti
    // HP user 2026-12-09 13:35: panggilan video dibuka dengan
    // speaker=ON tapi volTelpon 4/11 (suara pelan); toggle manual
    // off→on di tengah panggilan membuatnya kencang — penerapan
    // ulang rute di tengah jalan yang menyembuhkannya. Set awal
    // dari halaman terjadi SEBELUM pipeline audio WebView hidup,
    // dan di HyperOS bisa diterapkan setengah hati; pas connected
    // pipeline itu terbukti hidup, jadi refresh di sini meniru
    // persis gerakan manual yang terbukti manjur. TANPA mengubah
    // volume stream apa pun — cuma refresh routing (mode +
    // speakerphone) ke keadaan toggle saat ini.
    private fun refreshAudioRoutingOnConnected() {
        val on = speakerState
        setSpeakerInternal(on)
        D2Log.add("CALL", "audio routing di-refresh pas connected: speaker=" + if (on) "ON" else "OFF")
    }

    private fun openCall(peer: String, mode: String, role: String) {
        callPeer = peer; callMode = mode; callRole = role
        // v0.3.13: selama layar panggilan tampil, pesan masuk
        // tidak dinotifikasikan/dimeowkan (keputusan di service).
        ChatService.uiInCall = true
        D2Log.add("CALL", "openCall DIMULAI: peer=@" + peer + " mode=" + mode + " role=" + role)
        // SELURUH badan dibungkus try/catch: exception di pembuatan
        // WebView / baca asset / loadData dulu lolos begitu saja —
        // dari luar, activity yang mati di tengah peluncuran layar
        // panggilan kelihatan PERSIS seperti "layar tidak pernah
        // terbuka". Sekarang kegagalan di sini selalu berakhir dengan
        // baris Log + toast yang menyebut penyebabnya.
        try {
        try { audioManager().mode = AudioManager.MODE_IN_COMMUNICATION } catch (e: Exception) { }
        requestCallAudioFocus()
        // v0.3.12: bukti rute keluaran di awal panggilan — satu
        // baris [CALL] berisi mode AudioManager, speakerphone, dan
        // volume stream telepon. Kasus "connected tapi bisu" tidak
        // boleh lagi menyisakan pertanyaan apakah suara HP-nya
        // sendiri yang ketutup/mati rutenya. Tanpa ubah perilaku.
        try {
            val am = audioManager()
            val vol = am.getStreamVolume(AudioManager.STREAM_VOICE_CALL)
            val volMax = am.getStreamMaxVolume(AudioManager.STREAM_VOICE_CALL)
            @Suppress("DEPRECATION")
            val spk = am.isSpeakerphoneOn
            D2Log.add("CALL", "audio state: mode=" + am.mode + " speaker=" + (if (spk) "ON" else "OFF") + " volTelpon=" + vol + "/" + volMax)
        } catch (e: Exception) { }
        closeCallWebViewOnly()
        val wv = WebView(this)
        wv.settings.javaScriptEnabled = true
        wv.settings.domStorageEnabled = true
        wv.settings.mediaPlaybackRequiresUserGesture = false
        wv.webChromeClient = object : WebChromeClient() {
            override fun onPermissionRequest(request: PermissionRequest) {
                // Catat SUMBER DAYA yang diminta halaman (AUDIO_CAPTURE
                // saja = voice; +VIDEO_CAPTURE = video) — bukti kunci
                // kalau panggilan suara mati di gerbang izin WebView.
                D2Log.add("PAGE", "onPermissionRequest: grant " + request.resources.joinToString(","))
                request.grant(request.resources)
            }
            override fun onConsoleMessage(cm: android.webkit.ConsoleMessage): Boolean {
                D2Log.add("PAGE", "console." + cm.messageLevel() + ": " + cm.message() +
                    " (baris " + cm.lineNumber() + ")")
                return true
            }
        }
        wv.webViewClient = object : android.webkit.WebViewClient() {
            override fun onPageFinished(view: WebView?, url: String?) {
                D2Log.add("PAGE", "call.html selesai dimuat")
            }
            override fun onReceivedError(view: WebView?, req: android.webkit.WebResourceRequest?,
                                         err: android.webkit.WebResourceError?) {
                D2Log.add("PAGE", "call.html ERROR muat: " + (err?.description ?: "?"))
            }
        }
        wv.addJavascriptInterface(CallBridge(), "D2cat")
        val html = assets.open("call.html").bufferedReader(Charsets.UTF_8).readText()
        callOverlay.removeAllViews()
        callOverlay.addView(wv, FrameLayout.LayoutParams(-1, -1))
        callOverlay.visibility = View.VISIBLE
        callWebView = wv
        // base URL https dari server → origin aman buat getUserMedia/WebRTC
        wv.loadDataWithBaseURL(serverBase + "/", html, "text/html", "utf-8", null)
        window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)
        D2Log.add("CALL", "layar panggilan TERBUKA: overlay tampil, call.html dimuat (peer=@" + peer + " mode=" + mode + " role=" + role + ")")
        } catch (e: Exception) {
            D2Log.add("CALL", "GAGAL membuka layar panggilan: " + (e.message ?: e.javaClass.simpleName))
            toast("Gagal membuka layar panggilan: " + (e.message ?: e.javaClass.simpleName))
            try { closeCall() } catch (x: Exception) { /* abaikan */ }
        }
    }

    private fun closeCallWebViewOnly() {
        callWebView?.let {
            try { it.stopLoading(); it.destroy() } catch (e: Exception) { }
        }
        callWebView = null
    }

    private fun closeCall() {
        closeCallWebViewOnly()
        callOverlay.visibility = View.GONE
        ChatService.uiInCall = false
        callPeer = null; callRole = ""
        incomingOfferJson = null
        abandonCallAudioFocus()
        speakerState = false
        try {
            val am = audioManager()
            @Suppress("DEPRECATION")
            am.isSpeakerphoneOn = false
            am.mode = AudioManager.MODE_NORMAL
        } catch (e: Exception) { /* abaikan */ }
        window.clearFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)
    }

    inner class CallBridge {
        @JavascriptInterface
        fun cfg(): String {
            val o = JSONObject()
            o.put("ws", wsUrl())
            o.put("token", prefs.getString("token", "") ?: "")
            // v0.3.4: nama akun sendiri — halaman call memakainya buat
            // mengenali hangup artefak dari akun sendiri (Hub mengabari
            // socket media pas socket UTAMA akun yang sama putus) dan
            // mengabaikannya, bukan mengakhiri panggilan.
            o.put("me", myName ?: "")
            o.put("peer", callPeer ?: "")
            o.put("mode", callMode)
            o.put("role", callRole)
            // v0.3.5: toggle "Paksa Relay (TCP)" dari layar utama —
            // call.html membacanya buat iceTransportPolicy:"relay".
            o.put("relay", prefs.getBoolean("forceRelay", false))
            return o.toString()
        }
        @JavascriptInterface
        fun offer(): String = incomingOfferJson ?: ""
        @JavascriptInterface
        fun done() {
            D2Log.add("CALL", "call.html minta tutup (done())")
            runOnUiThread { closeCall() }
        }
        // Halaman call menyalurkan checkpoint + window.onerror ke Log
        // aplikasi lewat sini — error JS di WebView tidak lagi senyap.
        @JavascriptInterface
        fun log(msg: String) { D2Log.add("PAGE", msg) }
        @JavascriptInterface
        fun setSpeaker(on: Boolean) { runOnUiThread { setSpeakerInternal(on) } }
        // v0.3.13: halaman call menembak ini pas connectionState
        // jadi "connected" — Kotlin menerapkan ulang rute speaker
        // (refreshAudioRoutingOnConnected), obat volume speaker
        // pencetan pertama yang pelan.
        @JavascriptInterface
        fun connected() { runOnUiThread { refreshAudioRoutingOnConnected() } }
    }

    override fun onBackPressed() {
        when {
            callOverlay.visibility == View.VISIBLE -> { /* wajib tutup dari tombol di halaman call */ }
            incomingScr.visibility == View.VISIBLE -> { /* putuskan lewat tombol Tolak */ }
            mediaScr.visibility == View.VISIBLE -> closeMedia()
            logScr.visibility == View.VISIBLE -> showHome(true)
            chatScr.visibility == View.VISIBLE -> showHome(true)
            else -> super.onBackPressed()
        }
    }

    override fun onDestroy() {
        D2Log.add("APP", "MainActivity onDestroy (service tetap hidup)")
        D2Log.onNewLine = null
        // Service SENGAJA tidak dimatikan di sini: presence + panggilan
        // masuk harus tetap hidup pas activity pergi. Sink dilepas saja.
        ChatService.uiSink = null
        ChatService.uiStateSink = null
        ChatService.uiWriteSink = null
        ChatService.uiForeground = false
        if (svcBound) {
            try { unbindService(svcConn) } catch (e: Exception) { /* abaikan */ }
            svcBound = false; svc = null
        }
        closeCallWebViewOnly()
        super.onDestroy()
    }
}

// ================= Service latar depan: pemilik koneksi WebSocket =================
// Socket tinggal di service ini (bukan activity) supaya presence dan
// panggilan masuk tetap hidup waktu aplikasi pindah ke background —
// cara tes user memang bolak-balik APK ↔ browser. Service juga yang
// rajin ping 25 dtk, jadi server tidak memangkas kita sebagai zombie.
class ChatService : Service() {
    companion object {
        const val CHANNEL_ID = "d2cat"
        const val CALL_CHANNEL_ID = "d2cat-call"
        // Channel khusus notifikasi PESAN ("Pesan d2cat").
        // v0.3.17: ID BARU — channel lama sengaja bisu (v0.3.13) dan
        // channel Android tidak bisa diubah sesudah dibuat; lihat
        // blok pembuatan channel di onCreate.
        const val MSG_CHANNEL_ID = "d2cat_msg_v2"
        const val OLD_MSG_CHANNEL_ID = "d2cat-msg"
        const val NOTIF_ID = 42
        const val RING_ID = 43
        @Volatile var instance: ChatService? = null
        @Volatile var uiSink: ((String) -> Unit)? = null
        @Volatile var uiStateSink: ((String) -> Unit)? = null
        // v0.3.13: keadaan layar yang diterbitkan activity buat
        // keputusan notifikasi pesan di service — peer yang
        // percakapannya SEDANG TERBUKA di layar (null = tidak ada
        // percakapan yang terbuka) dan apakah layar panggilan
        // sedang tampil (selama telpon: tidak ada notif/meow).
        @Volatile var uiOpenConv: String? = null
        @Volatile var uiInCall: Boolean = false
        // Laporan "frame chat id X BARU SAJA tertulis ke socket" —
        // activity memasang timer ack 15 dtk dari sinyal ini, bukan
        // dari enqueue (defect v0.3.2: pesan ditandai ⚠️ padahal
        // masih mengantre di HP dan belum pernah keluar).
        @Volatile var uiWriteSink: ((String) -> Unit)? = null
        @Volatile var uiForeground: Boolean = false
    }
    inner class LocalBinder : android.os.Binder() {
        fun service(): ChatService = this@ChatService
    }

    private val binder = LocalBinder()
    // ===== SATU-SATUNYA pemilik socket di seluruh aplikasi =====
    // v0.3.3: field ini + flag di bawahnya adalah satu-satunya
    // kebenaran soal koneksi. Activity TIDAK PERNAH membuat WsClient
    // sendiri; dia cuma bertanya ke service (isAlive/socketReady).
    private var client: WsClient? = null
    // true selama sebuah upaya koneksi sedang berjalan (socket sudah
    // dibuat, handshake/auth belum selesai). connect() yang datang
    // di tengah upaya ini WAJIB no-op — v0.3.2 tidak punya flag ini:
    // onStartCommand (pulihkan token) dan callback bind activity
    // sama-sama memanggil connect() di detik yang sama, jagaannya
    // (isAuthed && isAlive) belum berlaku selama handshake, jadi
    // openSocket() jalan DUA KALI dan dua WsClient balapan.
    @Volatile private var connecting = false
    private var serverBase: String = MainActivity.DEFAULT_SERVER
    private var pendingAuth: JSONObject? = null
    private var stopped = true
    private var reconnectDelay = 3000L
    private val handler = Handler(Looper.getMainLooper())
    var authedUser: String? = null
        private set
    var isAuthed: Boolean = false
        private set
    private val pendingUi = mutableListOf<String>()
    @Volatile private var pingThread: Thread? = null

    // Antrean frame KELUAR, dikunci per-ID frame chat: kunci map =
    // "chat:<id>" buat frame chat (frame lain dapat kunci unik per
    // enqueue, tidak di-dedupe). Frame yang mau dikirim pas socket
    // lagi mati tidak dibuang — ditahan di sini dan di-flush
    // berurutan begitu auth-ok berikutnya. send() cuma mengembalikan
    // false kalau service memang berhenti (logout).
    // DEDUPE (v0.3.3): enqueue id yang SUDAH mengantre di sini atau
    // SUDAH tertulis-tapi-belum-diack (unackedIds) adalah NO-OP —
    // v0.3.2 meng-enqueue ulang frame yang sama pas user mengetuk
    // kirim-ulang, jadi flush menulisnya berkali-kali dan penerima
    // menerima "teskuy" tiga kali.
    // v0.3.10: nilai outbox sekarang pembungkus OutFrame — flag
    // `queued` membedakan frame yang masuk pas socket SIAP (ditulis
    // penulis sebagai "tertulis ke socket sekarang") dari frame
    // yang BENAR-BENAR mengantre pas socket mati (ditulis sebagai
    // "FLUSH dari antrean") — persis semantik Log versi sebelumnya.
    private class OutFrame(val text: String, var queued: Boolean)
    private val outbox = LinkedHashMap<String, OutFrame>()

    // ===== v0.3.10: thread penulis tunggal "d2cat-writer" =====
    // VONIS dari Log HP 2026-12-09 11:19: kegagalan tulis berantai
    // yang bikin socket copot-pasang tiap ±10 dtk ternyata
    // NetworkOnMainThreadException — send() lama menulis socket
    // LANGSUNG di thread pemanggil, dan pemanggilnya sering MAIN
    // THREAD (buka percakapan → chat-read; ketuk panggil →
    // call-start; buka tab online → users). Android melempar,
    // klien salah membaca "socket mati", reconnect paksa. Penulis
    // latar (ping service, flush) tidak pernah kena — makanya
    // harness JVM 200 dtk bersih: semua penulisnya thread latar.
    // Obatnya struktural: send() sekarang CUMA mengantre; SEMUA
    // tulisan socket (frame aplikasi, auth, ping, flush, bahkan
    // balasan Pong lewat writeDispatcher) dieksekusi thread ini.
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
                    D2Log.add("NET", "thread penulis kena exception: " + (e.message ?: e.javaClass.simpleName) + " — penulis LANJUT")
                }
            }
            D2Log.add("NET", "thread penulis selesai")
        }
    }
    private fun postWrite(task: () -> Unit) { startWriter(); writeQueue.offer(task) }
    private fun kickDrain() { postWrite { drainOutbox() } }
    private fun stopWriter() {
        writerRun = false
        writerThread?.interrupt()
        writerThread = null
    }
    // id frame chat yang sudah TERTULIS ke socket dan sedang
    // menunggu chat-ack. Dibersihkan pas ack-nya lewat, dan pas
    // socket mati (nasib frame di socket mayat tidak bisa dibuktikan
    // — activity menandainya ⚠️ lewat timer ack, dan ketukan kirim
    // ulang user meng-enqueue-nya lagi sebagai frame baru).
    private val unackedIds = mutableSetOf<String>()
    // Liveness versi klien: pong terakhir dari server. Socket yang
    // mati diam-diam (doze/radio putus tanpa FIN) kelihatan "hidup"
    // buat isAlive() — pong yang berhenti datang yang membongkarnya.
    @Volatile private var lastPongAt: Long = 0L
    @Volatile private var lastOpenAt: Long = 0L

    // Titipan panggilan masuk pas activity tidak di foreground:
    // offer disimpan (bukan dibuang) + notifikasi dering full-screen
    // diposting; activity mengambil titipan ini pas kembali tampil.
    @Volatile private var pendingOfferFrom: String? = null
    @Volatile private var pendingOfferMode: String = "voice"
    @Volatile private var pendingOfferJson: String? = null
    @Volatile private var pendingOfferAt: Long = 0L
    private var ringTimeout: Runnable? = null

    private fun prefs() = getSharedPreferences("d2cat", MODE_PRIVATE)
    private fun wsUrl(): String =
        serverBase.replaceFirst("https://", "wss://").replaceFirst("http://", "ws://").trimEnd('/') + "/ws"

    override fun onBind(intent: Intent?): IBinder = binder

    override fun onCreate() {
        super.onCreate()
        instance = this
        D2Log.init(this)
        D2Log.add("SVC", "ChatService dibuat (onCreate) — pemilik socket + antrean keluar")
        startWriter()
        val nm = getSystemService(NotificationManager::class.java)
        nm?.createNotificationChannel(
            NotificationChannel(CHANNEL_ID, "d2cat", NotificationManager.IMPORTANCE_LOW)
        )
        // Channel khusus dering panggilan masuk: prioritas tinggi,
        // bunyi ringtone + getar — syarat buat notifikasi
        // full-screen-intent yang membangunkan layar.
        val callAttrs = AudioAttributes.Builder()
            .setUsage(AudioAttributes.USAGE_NOTIFICATION_RINGTONE)
            .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
            .build()
        val callCh = NotificationChannel(CALL_CHANNEL_ID, "Panggilan masuk", NotificationManager.IMPORTANCE_HIGH)
        callCh.setSound(RingtoneManager.getDefaultUri(RingtoneManager.TYPE_RINGTONE), callAttrs)
        callCh.enableVibration(true)
        callCh.vibrationPattern = longArrayOf(0, 1000, 800, 1000)
        nm?.createNotificationChannel(callCh)
        // v0.3.17: channel notifikasi pesan BARU ("d2cat_msg_v2").
        // Akar masalah perangkingan shade (screenshot user
        // 2026-12-10 06:45, sama di dua HP): channel lama v0.3.13
        // SENGAJA BISU (setSound(null)) karena meow diputar manual
        // via MediaPlayer — tapi channel tanpa bunyi diperlakukan
        // HyperOS/Android sebagai notifikasi SENYAP: diturunkan ke
        // seksi bawah pembagi shade, di bawah notif Facebook/Lazada
        // berumur jam, lengkap dengan lencana bel dicoret, WALAU
        // IMPORTANCE_HIGH + MessagingStyle + when=now lengkap.
        // Perbaikan perangkingan v0.3.15 memang tidak akan pernah
        // menang selama channel-nya bisu. Channel tidak bisa diubah
        // sesudah dibuat → channel BARU yang bunyinya MEOW ITU
        // SENDIRI (res/raw/meow.wav sebagai android.resource Uri,
        // USAGE_NOTIFICATION) + getar; channel lama dihapus. Meow
        // manual di jalur notifikasi DICABUT (maybeNotifyChat) —
        // sekarang sistem yang memutar meow sebagai bunyi channel
        // pas notifikasi diposting, jadi tidak dobel.
        val msgAttrs = AudioAttributes.Builder()
            .setUsage(AudioAttributes.USAGE_NOTIFICATION)
            .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
            .build()
        val meowResId = resources.getIdentifier("meow", "raw", packageName)
        val msgSound = if (meowResId != 0)
            Uri.parse("android.resource://" + packageName + "/" + meowResId)
        else RingtoneManager.getDefaultUri(RingtoneManager.TYPE_NOTIFICATION)
        val msgCh = NotificationChannel(MSG_CHANNEL_ID, "Pesan d2cat", NotificationManager.IMPORTANCE_HIGH)
        msgCh.setSound(msgSound, msgAttrs)
        msgCh.enableVibration(true)
        nm?.createNotificationChannel(msgCh)
        try { nm?.deleteNotificationChannel(OLD_MSG_CHANNEL_ID) }
        catch (e: Exception) { /* abaikan — channel lama mungkin sudah tidak ada */ }
        startFg("d2cat — menyambung…")
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        // Dibangkitkan sistem (START_STICKY): pulihkan sesi dari token.
        val token = prefs().getString("token", null)
        if (!isAuthed && client?.isAlive() != true && !token.isNullOrEmpty()) {
            D2Log.add("SVC", "onStartCommand: pulihkan sesi dari token tersimpan")
            serverBase = prefs().getString("server", MainActivity.DEFAULT_SERVER) ?: MainActivity.DEFAULT_SERVER
            connect(serverBase, JSONObject().put("type", "auth").put("token", token))
        }
        return START_STICKY
    }

    override fun onDestroy() {
        D2Log.add("SVC", "ChatService DIHANCURKAN (onDestroy) — socket + antrean keluar ikut mati")
        if (instance === this) instance = null
        stopped = true
        connecting = false
        pingThread?.interrupt()
        stopWriter()
        stopRingtone()
        client?.close()
        super.onDestroy()
    }

    private fun startFg(text: String) {
        val launch = PendingIntent.getActivity(
            this, 0, Intent(this, MainActivity::class.java), PendingIntent.FLAG_IMMUTABLE
        )
        val notif = Notification.Builder(this, CHANNEL_ID)
            .setSmallIcon(android.R.drawable.stat_notify_chat)
            .setContentTitle("d2cat")
            .setContentText(text)
            .setContentIntent(launch)
            .setOngoing(true)
            .build()
        if (Build.VERSION.SDK_INT >= 29) {
            startForeground(NOTIF_ID, notif, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
        } else {
            startForeground(NOTIF_ID, notif)
        }
    }

    fun connect(base: String, auth: JSONObject?) {
        serverBase = base
        if (auth != null) pendingAuth = auth
        stopped = false
        val c = client
        if (c != null && c.isAlive()) {
            if (isAuthed) {
                // Socket sehat & sudah authed: auth token duplikat →
                // abaikan. Login/register BARU di atas socket yang
                // sudah authed tidak akan diproses server (frame auth
                // kedua diperlakukan sebagai pesan biasa) → buka
                // socket baru khusus buat auth itu.
                if (auth == null || auth.optString("type") == "auth") return
                openSocket()
                return
            }
            // Socket hidup tapi BELUM authed (handshake/auth sedang
            // berjalan): onOpen akan mengirim pendingAuth TERBARU.
            // JANGAN buka socket kedua — persis balapan inilah yang
            // melahirkan socket ganda di log 06:50:49.
            return
        }
        // Upaya koneksi sedang berjalan (WsClient-nya belum sempat
        // isAlive / sudah ditutup tapi callback-nya belum datang):
        // panggilan connect() kedua adalah no-op.
        if (connecting) return
        openSocket()
    }

    // Pastikan ada koneksi atau upaya koneksi. Dipakai send() pas
    // frame terpaksa mengantre: mengantre tanpa ada yang menyambung
    // ulang = mengantre selamanya.
    private fun ensureConnection() {
        if (stopped) return
        val c = client
        if (isAuthed && c != null && c.isAlive()) return
        if (connecting) return
        if (c != null && c.isAlive()) return // handshake/auth di perjalanan
        val token = prefs().getString("token", null)
        if (!token.isNullOrEmpty()) {
            // Token selalu menang: jangan pernah reconnect memakai
            // frame register/login lama (lihat catatan di auth-ok).
            pendingAuth = JSONObject().put("type", "auth").put("token", token)
            openSocket()
        } else if (pendingAuth != null) {
            openSocket()
        }
    }

    // true = terkirim sekarang, atau diterima antrean (pasti di-flush
    // pas auth-ok berikutnya). false = service berhenti (logout) —
    // frame pasti tidak terkirim, pemanggil WAJIB menandai gagal.
    // Catat jalur kirim KHUSUS frame chat (frame lain dicatat di
    // titik panggilnya masing-masing; ping tidak dicatat — berisik).
    private fun logChatPath(text: String, path: String) {
        val m = try { JSONObject(text) } catch (e: Exception) { return }
        if (m.optString("type") != "chat") return
        D2Log.add("CHAT", "frame chat ke @" + m.optString("to") + " id=" + m.optString("id") + " → " + path)
    }

    // id frame chat ("" kalau bukan frame chat / tidak bawa id).
    private fun chatIdOf(text: String): String {
        val m = try { JSONObject(text) } catch (e: Exception) { return "" }
        return if (m.optString("type") == "chat") m.optString("id") else ""
    }
    private var anonKeyCounter = 0
    // Kunci dedupe outbox: frame chat dikunci id-nya; frame lain
    // (users/chat-read/call-start/…) tidak di-dedupe — kunci unik.
    private fun outboxKeyOf(text: String): String {
        val id = chatIdOf(text)
        return if (id.isNotEmpty()) "chat:" + id else "raw:" + (++anonKeyCounter)
    }

    // Catat frame chat yang BARU tertulis ke socket: masuk daftar
    // tunggu-ack + kabari activity supaya timer ack 15 dtk-nya mulai
    // dari momen tulis ini (bukan dari enqueue).
    private fun noteWritten(text: String) {
        val id = chatIdOf(text)
        if (id.isEmpty()) return
        synchronized(unackedIds) { unackedIds.add(id) }
        try { uiWriteSink?.invoke(id) } catch (e: Exception) { /* abaikan */ }
    }

    fun send(text: String): Boolean {
        if (stopped) {
            logChatPath(text, "DITOLAK — service berhenti (logout)")
            return false
        }
        val chatId = chatIdOf(text)
        // DEDUPE: id yang sudah mengantre atau sudah tertulis-tapi-
        // belum-diack TIDAK dikirim/di-enqueue dua kali. Buat yang
        // sudah tertulis: picu lagi sinyal tulisnya — buat activity
        // itu artinya "pasang ulang timer ack" (kasus ketuk kirim
        // ulang pada pesan yang sebenarnya sudah di kawat).
        if (chatId.isNotEmpty()) {
            val state = synchronized(outbox) {
                when {
                    outbox.containsKey("chat:" + chatId) -> 1
                    synchronized(unackedIds) { unackedIds.contains(chatId) } -> 2
                    else -> 0
                }
            }
            if (state == 1) {
                logChatPath(text, "SUDAH di antrean outbox — dedupe, tidak digandakan")
                return true
            }
            if (state == 2) {
                logChatPath(text, "SUDAH tertulis & menunggu ack — dedupe, timer ack dipasang ulang")
                try { uiWriteSink?.invoke(chatId) } catch (e: Exception) { /* abaikan */ }
                return true
            }
        }
        // v0.3.10: send() TIDAK PERNAH menulis socket di thread
        // pemanggil — titik. Versi lama menulis langsung di sini;
        // pemanggil dari MAIN THREAD (klik UI) langsung kena
        // NetworkOnMainThreadException yang terbaca sebagai socket
        // mati → reconnect paksa berantai (Log HP 2026-12-09 11:19:
        // chat-read/call-start/users semua gagal dengan exception
        // itu). Sekarang: frame SELALU masuk outbox, thread penulis
        // "d2cat-writer" yang menulisnya — kesiapan socket dibaca di
        // sana dari socket yang sama (satu-satunya milik service).
        val ready = isAuthed && client?.isAlive() == true
        synchronized(outbox) {
            outbox[outboxKeyOf(text)] = OutFrame(text, !ready)
            while (outbox.size > 100) {
                val eldest = outbox.keys.firstOrNull() ?: break
                outbox.remove(eldest)
            }
        }
        if (!ready) {
            logChatPath(text, "masuk ANREAN outbox service (socket belum siap, flush pas auth-ok)")
            ensureConnection()
        }
        kickDrain()
        return true
    }

    // flushOutbox sekarang cuma MENENDANG thread penulis — tulisan
    // benerannya terjadi di drainOutbox() di thread "d2cat-writer"
    // (v0.3.10). Pemanggilnya (auth-ok di loop baca) tidak menulis
    // socket sendiri lagi.
    private fun flushOutbox() { kickDrain() }

    // Tulis semua isi outbox ke socket aktif, masing-masing TEPAT
    // SEKALI: entri dicabut dari map SEBELUM ditulis, jadi drain
    // kedua (atau drain yang tumpang tindih) tidak bisa menulis
    // frame yang sama lagi. Tulis yang gagal di tengah → sisanya
    // dikembalikan ke kepala antrean (ditandai queued), urutan
    // dipertahankan. Berjalan HANYA di thread penulis.
    private fun drainOutbox() {
        val c = client ?: return
        if (!isAuthed) return
        var n = 0
        while (true) {
            if (client !== c) break // socket diganti di tengah drain
            val entry = synchronized(outbox) {
                val it = outbox.entries.firstOrNull()
                if (it == null) null else { val e = it.key to it.value; outbox.remove(it.key); e }
            } ?: break
            if (c.send(entry.second.text)) {
                if (entry.second.queued) {
                    logChatPath(entry.second.text, "FLUSH dari antrean → tertulis ke socket")
                    n++
                } else {
                    logChatPath(entry.second.text, "tertulis ke socket sekarang (menunggu ack server)")
                }
                noteWritten(entry.second.text)
            } else {
                synchronized(outbox) {
                    val rest = LinkedHashMap(outbox)
                    outbox.clear()
                    outbox[entry.first] = OutFrame(entry.second.text, true)
                    outbox.putAll(rest)
                }
                D2Log.add("SVC", "flushOutbox: tulis GAGAL di tengah — sisa antrean dikembalikan")
                break
            }
        }
        if (n > 0) D2Log.add("SVC", "flushOutbox: " + n + " frame terkirim dari antrean")
    }

    fun isAlive(): Boolean = isAuthed && client?.isAlive() == true

    fun disconnectAndStop() {
        D2Log.add("SVC", "disconnectAndStop (logout) — service berhenti total")
        stopped = true
        connecting = false
        pingThread?.interrupt()
        stopWriter()
        isAuthed = false; authedUser = null
        synchronized(outbox) { outbox.clear() }
        synchronized(unackedIds) { unackedIds.clear() }
        pendingOfferFrom = null; pendingOfferJson = null
        cancelRinging()
        handler.removeCallbacksAndMessages(null)
        client?.close(); client = null
        stopForeground(STOP_FOREGROUND_REMOVE)
        stopSelf()
    }

    private fun openSocket() {
        lastOpenAt = System.currentTimeMillis()
        val old = client
        client = null
        old?.close()
        connecting = true
        isAuthed = false
        // Socket lama mati = frame tertulis-belum-diack di socket itu
        // tidak terlacak lagi (lihat catatan di unackedIds).
        synchronized(unackedIds) { unackedIds.clear() }
        D2Log.add("NET", "membuka socket ke " + wsUrl())
        lateinit var c: WsClient
        c = WsClient(wsUrl(), object : WsClient.Listener {
            override fun onOpen() {
                connecting = false
                if (client !== c) {
                    // Socket ini sudah digantikan selagi handshake —
                    // jangan kirim auth, jangan sentuh state service.
                    D2Log.add("NET", "onOpen dari socket BASI — diabaikan")
                    return
                }
                D2Log.add("NET", "socket TERBUKA — kirim auth (" + (pendingAuth?.optString("type") ?: "?") + ")")
                // Auth dikirim lewat INSTANS INI SENDIRI. v0.3.2
                // mengirim lewat field `client` — pas dua socket
                // balapan, auth-nya mendarat di socket yang salah
                // (atau hilang), dan socket satunya tidak pernah
                // auth sama sekali.
                // v0.3.10: tulisannya diserahkan ke thread penulis
                // (postWrite) — onOpen berjalan di thread koneksi
                // WsClient; seragamkan: TIDAK ADA tulisan socket di
                // luar "d2cat-writer".
                val auth = pendingAuth
                if (auth != null) {
                    postWrite {
                        if (client === c && !c.send(auth.toString())) {
                            D2Log.add("NET", "kirim auth GAGAL di onOpen — socket dianggap mati")
                        }
                    }
                }
            }
            override fun onMessage(text: String) {
                if (client !== c) return // pesan socket basi: bukan sesi kita lagi
                handleSvcMsg(text)
            }
            override fun onClosed(reason: String) {
                if (client !== c) {
                    // Callback socket LAMA (yang sudah digantikan)
                    // TIDAK BOLEH menyentuh state socket yang sekarang:
                    // v0.3.2 membiarkannya meng-nol-kan isAuthed dan
                    // menjadwalkan reconnect liar di atas socket yang
                    // sehat — itulah "socket belum siap" palsu dan
                    // reconnect berantai di log user.
                    D2Log.add("NET", "socket lama TUTUP (" + reason + ") — diabaikan, bukan socket aktif")
                    return
                }
                D2Log.add("NET", "socket TUTUP: " + reason)
                connecting = false
                isAuthed = false
                synchronized(unackedIds) { unackedIds.clear() }
                uiStateSink?.invoke(reason)
                scheduleReconnect()
            }
        })
        c.onWriteError = {
            if (client === c) {
                D2Log.add("NET", "tulis frame GAGAL (" + c.lastWriteError + ") — socket dianggap mati, paksa reconnect")
                forceReconnect("tulis gagal")
            }
        }
        // v0.3.10: balasan Pong dari loop baca socket ini juga
        // ditulis oleh thread penulis (lihat writeDispatcher).
        c.writeDispatcher = { r -> postWrite { r.run() } }
        client = c
        c.connect()
        startPingLoop(c)
    }

    // Reconnect paksa SEKARANG (bukan menunggu jadwal): dipakai pas
    // terdeteksi socket zombie / tulis gagal. Berjaga dobel: cuma
    // jalan kalau `c` memang masih socket aktif.
    private fun forceReconnect(why: String) {
        val c = client ?: return
        D2Log.add("NET", "RECONNECT PAKSA (" + why + ")")
        val token = prefs().getString("token", null)
        if (!token.isNullOrEmpty()) {
            pendingAuth = JSONObject().put("type", "auth").put("token", token)
        }
        // openSocket() menutup `c` dan memasang socket + loop ping
        // baru. Callback onClosed milik `c` akan tiba sebagai socket
        // BASI (client sudah berganti) dan diabaikan dengan aman.
        openSocket()
    }

    // Loop ping di THREAD SENDIRI (v0.3.3). v0.3.2 menaruhnya di
    // Handler looper utama: satu pekerjaan UI/log yang menyumbat
    // looper bisa menelantarkan ping, dan satu exception di badan
    // Runnable membunuh loop-nya diam-diam (postDelayed berikutnya
    // tidak pernah dipasang). Di sini: tiap iterasi dibungkus
    // try/catch yang MENCATAT dan MELANJUTKAN loop; loop cuma keluar
    // karena socket diganti / service berhenti / reconnect paksa
    // (yang membuka socket baru + loop baru lewat openSocket()).
    // Kegagalan TULIS ping sekarang dicek dan dicatat — v0.3.2
    // mengabaikan return send() di sini, jadi ping yang tidak pernah
    // meninggalkan HP kelihatan persis seperti ping yang terkirim.
    private fun startPingLoop(c: WsClient) {
        val t = thread(name = "d2cat-ping") {
            var lastGapLogAt = 0L
            while (!stopped && client === c) {
                try { Thread.sleep(25000) } catch (e: InterruptedException) { break }
                if (stopped || client !== c) break
                try {
                    if (!isAuthed) continue
                    val gap = if (lastPongAt > 0) System.currentTimeMillis() - lastPongAt else 0L
                    // Gap pong >40 dtk dicatat (maks sekali per 30 dtk
                    // biar Log tidak banjir): tanda koneksi mulai
                    // busuk (doze/radio) SEBELUM benar-benar putus.
                    if (gap > 40000 && System.currentTimeMillis() - lastGapLogAt > 30000) {
                        lastGapLogAt = System.currentTimeMillis()
                        D2Log.add("NET", "gap pong " + (gap / 1000) + "s (>40s) — koneksi mencurigakan")
                    }
                    // Socket kelihatan hidup tapi pong berhenti >70 dtk
                    // = koneksi mati diam-diam. Paksa socket baru
                    // daripada terus mengirim ke lubang.
                    if (gap > 70000) {
                        D2Log.add("NET", "pong berhenti >70s → RECONNECT PAKSA (socket zombie)")
                        forceReconnect("pong berhenti >70s")
                        break
                    }
                    if (c.isAlive()) {
                        // v0.3.10: tulisan ping juga lewat thread
                        // penulis. Hasilnya dicek DI DALAM tugas
                        // penulis (bukan sinkron di sini): gagal →
                        // reconnect paksa dari sana; loop ini sendiri
                        // akan keluar sendiri pas client berganti.
                        postWrite {
                            if (!stopped && client === c) {
                                val okSend = c.send(JSONObject().put("type", "ping").toString())
                                if (!okSend) {
                                    D2Log.add("NET", "tulis ping GAGAL — paksa reconnect")
                                    forceReconnect("tulis ping gagal")
                                }
                            }
                        }
                    } else {
                        D2Log.add("NET", "loop ping: socket sudah tidak hidup — berhenti (reconnect diurus onClosed/jadwal)")
                        break
                    }
                } catch (e: Exception) {
                    // Loop TIDAK BOLEH mati karena satu iterasi yang
                    // sial: catat, lalu lanjut ke iterasi berikutnya.
                    D2Log.add("NET", "loop ping kena exception: " + (e.message ?: e.javaClass.simpleName) + " — loop LANJUT")
                }
            }
            D2Log.add("NET", "loop ping selesai (socket diganti / service berhenti / reconnect paksa)")
        }
        pingThread = t
    }

    private fun scheduleReconnect() {
        if (stopped) return
        val token = prefs().getString("token", null)
        if (token.isNullOrEmpty()) return
        D2Log.add("NET", "jadwal reconnect dalam " + reconnectDelay + "ms")
        handler.postDelayed({
            if (!stopped && !isAuthed) {
                D2Log.add("NET", "reconnect: membuka socket baru pakai token")
                pendingAuth = JSONObject().put("type", "auth").put("token", token)
                openSocket()
            }
        }, reconnectDelay)
        reconnectDelay = minOf(15000L, (reconnectDelay * 1.5).toLong())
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
                D2Log.add("AUTH", "auth-ok di service sebagai @" + (authedUser ?: ""))
                val t = m.optString("token", "")
                if (t.isNotEmpty()) {
                    prefs().edit().putString("token", t).apply()
                    // Normalisasi frame auth: sesudah auth pertama
                    // berhasil, pendingAuth SELALU diganti frame
                    // token. Tanpa ini, reconnect sesudah sesi yang
                    // dimulai dari REGISTER akan mengirim ulang frame
                    // register → server menolak "Username sudah
                    // dipakai" → auth-error menghentikan service
                    // (ketahuan harness JVM v0.3.3, bukan teori).
                    pendingAuth = JSONObject().put("type", "auth").put("token", t)
                }
                startFg("d2cat terhubung sebagai @" + (authedUser ?: ""))
                // Antar semua frame yang diantrekan selama socket mati.
                flushOutbox()
            }
            "auth-error" -> {
                // Token/akun ditolak: berhenti mencoba sampai ada connect() baru.
                D2Log.add("AUTH", "auth-error di service: " + m.optString("error") + " — berhenti mencoba")
                isAuthed = false
                connecting = false
                stopped = true
                synchronized(outbox) { outbox.clear() }
                synchronized(unackedIds) { unackedIds.clear() }
            }
            "chat-ack" -> {
                // Dicatat di service juga (bukan cuma activity): ack
                // adalah FAKTA pengiriman — harus ada di Log walau
                // activity lagi mati pas ack datang.
                D2Log.add("CHAT", "chat-ack di service: to=@" + m.optString("to") +
                    " status=" + m.optString("status") + " id=" + m.optString("id"))
                // id ini lunas: keluar dari daftar tertulis-belum-diack.
                val ackId = m.optString("id")
                if (ackId.isNotEmpty()) synchronized(unackedIds) { unackedIds.remove(ackId) }
            }
            "chat-read" -> {
                D2Log.add("CHAT", "chat-read di service dari @" + m.optString("from"))
            }
            "chat-delete" -> {
                // v0.3.7: dicatat saja — penerapan ke percakapan ada
                // di activity (frame ini diteruskan ke uiSink di bawah).
                D2Log.add("CHAT", "chat-delete di service dari @" + m.optString("from") + " id=" + m.optString("id"))
            }
            "chat-edit" -> {
                D2Log.add("CHAT", "chat-edit di service dari @" + m.optString("from") + " id=" + m.optString("id"))
            }
            "pong" -> {
                lastPongAt = System.currentTimeMillis()
            }
            "hangup" -> {
                // v0.3.13: kaki panggilan mana pun yang berakhir =
                // ringtone meow berhenti juga (dering foreground
                // ditutup activity lewat hideIncoming; jalur titipan
                // dibersihkan di bawah — stopRingtone di sini
                // menutup semua jalurnya).
                stopRingtone()
                // Penelpon menyerah selagi kita cuma bisa nitip dering:
                // bersihkan titipan + matikan notifikasi dering.
                if (pendingOfferFrom != null && m.optString("from") == pendingOfferFrom) {
                    D2Log.add("CALL", "penelpon @" + pendingOfferFrom + " menutup — titipan offer dibersihkan")
                    pendingOfferFrom = null; pendingOfferJson = null
                    cancelRinging()
                }
            }
            "call-offer" -> {
                val offerPayload = m.optJSONObject("payload")
                D2Log.add("CALL", "call-offer MASUK di service dari @" + m.optString("from") +
                    " mode=" + (offerPayload?.optString("mode", "voice") ?: "voice") +
                    " (uiForeground=" + uiForeground + ", uiSink=" + (if (uiSink != null) "ada" else "NULL") + ")")
                // v0.3.4: offer RESTART (renegosiasi ICE) tidak boleh
                // di-stash / di-deringkan seperti panggilan baru —
                // socket media halaman call menerima salinannya
                // langsung dan menanganinya di dalam panggilan yang
                // sedang jalan.
                if (offerPayload?.optBoolean("restart", false) == true) {
                    D2Log.add("CALL", "offer RESTART dari @" + m.optString("from") +
                        " — tidak di-stash/dideringkan (renegosiasi media)")
                    val fsink = uiSink
                    if (uiForeground && fsink != null) fsink.invoke(text)
                    return
                }
                val sink = uiSink
                if (uiForeground && sink != null) {
                    D2Log.add("CALL", "offer diteruskan ke activity (foreground)")
                    sink.invoke(text); return
                }
                // Background: offer TIDAK BOLEH cuma mengandalkan
                // startActivity — Android 10+ (apalagi HyperOS) rajin
                // memblokir peluncuran activity dari background secara
                // DIAM-DIAM, dan versi lama persis kehilangan offer-nya
                // di sini (tidak ada notif, tidak ada antrean — user
                // baru tahu ada panggilan pas membuka aplikasi sendiri).
                // Sekarang: titipkan offer ke service + bunyikan
                // notifikasi dering full-screen-intent + TETAP coba
                // luncurkan activity langsung.
                val payload = m.optJSONObject("payload")
                val from = m.optString("from")
                val mode = payload?.optString("mode", "voice") ?: "voice"
                val offerJson = payload?.toString() ?: ""
                pendingOfferFrom = from
                pendingOfferMode = mode
                pendingOfferJson = offerJson
                pendingOfferAt = System.currentTimeMillis()
                D2Log.add("CALL", "titipan offer DISIMPAN (dari @" + from + ", berlaku 45s)")
                postRingNotification(from, mode, offerJson)
                // HP ini memang berdering (notif tampil) → kabari penelpon.
                // v0.3.10: lewat send() service (antre + thread penulis),
                // bukan client?.send langsung dari thread loop baca.
                send(JSONObject().put("type", "ringing").put("to", from).toString())
                val intent = Intent(this, MainActivity::class.java).apply {
                    addFlags(
                        Intent.FLAG_ACTIVITY_NEW_TASK or
                            Intent.FLAG_ACTIVITY_CLEAR_TOP or
                            Intent.FLAG_ACTIVITY_SINGLE_TOP
                    )
                    putExtra("inc_from", from)
                    putExtra("inc_mode", mode)
                    putExtra("inc_offer", offerJson)
                }
                try {
                    startActivity(intent)
                    D2Log.add("CALL", "peluncuran langsung activity: diajukan (hasil akhir diputuskan Android/HyperOS)")
                } catch (e: Exception) {
                    D2Log.add("CALL", "peluncuran langsung activity GAGAL: " + (e.message ?: e.javaClass.simpleName) +
                        " — andalan tersisa: notif full-screen + titipan")
                }
                return
            }
            "chat" -> {
                // v0.3.13: keputusan notifikasi + meow diambil di
                // sini, SEBELUM frame diteruskan — service selalu
                // hidup, activity belum tentu.
                maybeNotifyChat(m)
                val sink = uiSink
                if (sink != null) { sink.invoke(text); return }
                // Activity lagi tidak ada: antrekan buat UI.
                D2Log.add("CHAT", "chat masuk dari @" + m.optString("from") + " pas activity mati → diantrekan buat UI")
                synchronized(pendingUi) { pendingUi.add(text) }
                return
            }
            "call-log" -> {
                // v0.3.9: catatan panggilan TIDAK boleh hilang cuma
                // karena activity lagi mati — perlakukan seperti
                // chat: teruskan ke UI, atau antrekan buat UI.
                D2Log.add("CALL", "call-log di service dari @" + m.optString("from") +
                    " outcome=" + m.optString("outcome") + " mode=" + m.optString("mode"))
                val sink = uiSink
                if (sink != null) { sink.invoke(text); return }
                synchronized(pendingUi) { pendingUi.add(text) }
                return
            }
        }
        uiSink?.invoke(text)
    }

    fun flushPendingToUi() {
        val sink = uiSink ?: return
        val items: List<String>
        synchronized(pendingUi) { items = pendingUi.toList(); pendingUi.clear() }
        for (t in items) sink.invoke(t)
    }

    // Notifikasi dering full-screen-intent: mekanisme resmi Android
    // 10+ buat membangunkan layar dengan UI panggilan masuk walau
    // aplikasi di background. Isi intent-nya sama dengan peluncuran
    // langsung (extras inc_*) → MainActivity.handleIncomingIntent
    // yang memprosesnya jadi layar panggilan masuk.
    private fun postRingNotification(from: String, mode: String, offerJson: String) {
        val intent = Intent(this, MainActivity::class.java).apply {
            addFlags(
                Intent.FLAG_ACTIVITY_NEW_TASK or
                    Intent.FLAG_ACTIVITY_CLEAR_TOP or
                    Intent.FLAG_ACTIVITY_SINGLE_TOP
            )
            putExtra("inc_from", from)
            putExtra("inc_mode", mode)
            putExtra("inc_offer", offerJson)
        }
        val pi = PendingIntent.getActivity(
            this, RING_ID, intent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val kind = if (mode == "video") "Panggilan video d2cat" else "Panggilan suara d2cat"
        val notif = Notification.Builder(this, CALL_CHANNEL_ID)
            .setSmallIcon(android.R.drawable.stat_notify_chat)
            .setContentTitle("📲 @" + from)
            .setContentText(kind + " — ketuk untuk menjawab")
            .setCategory(Notification.CATEGORY_CALL)
            .setPriority(Notification.PRIORITY_MAX)
            .setContentIntent(pi)
            .setFullScreenIntent(pi, true)
            .setOngoing(true)
            .setVisibility(Notification.VISIBILITY_PUBLIC)
            .build()
        try {
            getSystemService(NotificationManager::class.java)?.notify(RING_ID, notif)
            D2Log.add("CALL", "notifikasi dering TERPOSTING (id=" + RING_ID + ", fullScreenIntent=true, dari @" + from + ")")
        } catch (e: Exception) {
            D2Log.add("CALL", "notifikasi dering GAGAL diposting: " + (e.message ?: "?") + " — titipan offer tetap disimpan")
        }
        // v0.3.13: dering background juga BERSUARA meow (loop di
        // service) — notifikasi channel dering tetap berbunyi
        // ringtone bawaan HP dari channel-nya; meow adalah lapisan
        // khas d2cat di atasnya, berhenti bareng deringnya.
        startRingtone()
        // Dering tidak boleh abadi: bersihkan titipan + notif sesudah
        // 45 dtk kalau tidak ada yang menjawab/menolak/menutup.
        ringTimeout?.let { handler.removeCallbacks(it) }
        val r = Runnable {
            if (pendingOfferFrom == from) {
                D2Log.add("CALL", "titipan offer dari @" + from + " KEDALUWARSA (45s tanpa jawaban) — dibersihkan")
                pendingOfferFrom = null; pendingOfferJson = null
            }
            cancelRinging()
            stopRingtone()
        }
        ringTimeout = r
        handler.postDelayed(r, 45000)
    }

    fun cancelRinging() {
        ringTimeout?.let { handler.removeCallbacks(it) }
        ringTimeout = null
        try { getSystemService(NotificationManager::class.java)?.cancel(RING_ID) }
        catch (e: Exception) { /* abaikan */ }
    }

    // ===== MEOW — bunyi khas d2cat =====
    // Aset assets/meow.wav (sintesis: f0 meluncur 620→960→420 Hz,
    // vibrato + harmonik, 0,8 dtk). Dua pemakai:
    //  (1) v0.3.17: bunyi PESAN = bunyi channel notifikasi
    //      "d2cat_msg_v2" — berkas yang sama disalin ke
    //      res/raw/meow.wav dan diputar SISTEM pas notifikasi
    //      diposting (lihat pembuatan channel di onCreate). TIDAK
    //      ada lagi pemutar manual buat pesan: channel bisu +
    //      putar manual (cara v0.3.13) terbukti menurunkan notif
    //      pesan ke seksi senyap shade.
    //  (2) startRingtone()/stopRingtone() — loop meow berjeda
    //      1,2 dtk via MediaPlayer selama panggilan masuk berdering
    //      (layar dering foreground ATAU titipan background).
    //      Pemutarnya SATU di service: start dari jalur mana pun
    //      idempoten, stop dari titik mana pun (terima/tolak/
    //      timeout/penelpon menutup) mematikan loop yang sama.
    private var ringPlayer: MediaPlayer? = null
    @Volatile private var ringtoneOn = false
    private val ringRestart = Runnable { startRingCycle() }

    private fun newMeowPlayer(usage: Int): MediaPlayer? {
        return try {
            val mp = MediaPlayer()
            val afd = assets.openFd("meow.wav")
            try { mp.setDataSource(afd.fileDescriptor, afd.startOffset, afd.length) }
            finally { afd.close() }
            mp.setAudioAttributes(
                AudioAttributes.Builder()
                    .setUsage(usage)
                    .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
                    .build()
            )
            mp.prepare()
            mp
        } catch (e: Exception) {
            D2Log.add("SVC", "meow GAGAL disiapkan: " + (e.message ?: e.javaClass.simpleName))
            null
        }
    }

    fun startRingtone() {
        if (ringtoneOn) return
        ringtoneOn = true
        D2Log.add("CALL", "ringtone meow MULAI (loop, jeda 1,2 dtk)")
        startRingCycle()
    }

    private fun startRingCycle() {
        if (!ringtoneOn) return
        stopRingPlayer()
        val mp = newMeowPlayer(AudioAttributes.USAGE_NOTIFICATION_RINGTONE) ?: return
        ringPlayer = mp
        mp.setOnCompletionListener {
            // jeda antar-meow: jadwalkan putaran berikutnya; flag
            // ringtoneOn yang memutuskan lanjut atau berhenti.
            if (ringtoneOn) handler.postDelayed(ringRestart, 1200)
        }
        try { mp.start() } catch (e: Exception) {
            D2Log.add("CALL", "ringtone meow GAGAL diputar: " + (e.message ?: e.javaClass.simpleName))
        }
    }

    private fun stopRingPlayer() {
        try { ringPlayer?.stop() } catch (e: Exception) { /* abaikan */ }
        try { ringPlayer?.release() } catch (e: Exception) { /* abaikan */ }
        ringPlayer = null
    }

    fun stopRingtone() {
        if (!ringtoneOn && ringPlayer == null) return
        ringtoneOn = false
        handler.removeCallbacks(ringRestart)
        stopRingPlayer()
        D2Log.add("CALL", "ringtone meow BERHENTI")
    }

    // Activity mengambil titipan offer pas kembali ke foreground.
    // Titipan yang basi (>45 dtk) dibuang — panggilannya sudah lewat.
    fun takePendingOffer(): Triple<String, String, String>? {
        val from = pendingOfferFrom ?: return null
        val fresh = System.currentTimeMillis() - pendingOfferAt < 45000
        val out = if (fresh) Triple(from, pendingOfferMode, pendingOfferJson ?: "") else null
        if (fresh) D2Log.add("CALL", "titipan offer dari @" + from + " DIAMBIL activity")
        else D2Log.add("CALL", "titipan offer dari @" + from + " sudah BASI (>45s) — dibuang")
        pendingOfferFrom = null; pendingOfferJson = null
        // Titipan SEGAR: ringtone TIDAK dihentikan — deringnya
        // pindah ke layar panggilan masuk activity (loop service
        // yang sama terus bunyi; hideIncoming yang mematikannya).
        if (!fresh) { cancelRinging(); stopRingtone() }
        return out
    }

    // v0.3.13: keputusan notifikasi pesan. Notif (dan bunyi meow
    // dari channel-nya — v0.3.17) HANYA kalau: bukan pesan sendiri,
    // percakapan si pengirim TIDAK sedang terbuka di layar
    // (uiOpenConv yang diterbitkan activity — frame yang
    // percakapannya lagi dibuka dirender langsung oleh activity),
    // dan tidak sedang di dalam panggilan (uiInCall). Selain itu
    // frame diteruskan seperti biasa apa pun hasil keputusan ini.
    private fun maybeNotifyChat(m: JSONObject) {
        val from = m.optString("from")
        if (from.isEmpty()) return
        val key = from.trim().trimStart('@').lowercase()
        val meKey = (authedUser ?: "").trim().trimStart('@').lowercase()
        if (meKey.isNotEmpty() && key == meKey) return
        if (uiInCall) {
            D2Log.add("CHAT", "chat dari @" + from + " pas lagi telpon → tanpa notif/meow")
            return
        }
        val openKey = uiOpenConv?.trim()?.trimStart('@')?.lowercase()
        if (uiForeground && openKey != null && openKey == key) return
        val media = m.optJSONObject("media")
        val body = m.optString("body")
        val snippet = when {
            media != null -> {
                val label = when (media.optString("kind")) {
                    "image" -> "📷 Foto"
                    "video" -> "🎬 Video"
                    else -> "📄 " + media.optString("name").ifEmpty { "File" }
                }
                if (body.isNotEmpty()) label + ": " + body else label
            }
            else -> body
        }
        postMsgNotification(from, snippet, m.optLong("ts", 0L))
        // v0.3.17: TIDAK ada putar meow manual di sini lagi — bunyi
        // pesan sekarang adalah bunyi channel "d2cat_msg_v2" (meow
        // dari res/raw) yang diputar SISTEM pas notifikasi ini
        // diposting. Dulu service memutar sendiri via MediaPlayer
        // dan channel-nya bisu — dan channel bisu itulah yang
        // menurunkan notif ke seksi senyap shade.
    }

    private fun msgNotifId(peer: String): Int =
        3000 + (peer.trim().trimStart('@').lowercase().hashCode() and 0x3FFF)

    // v0.3.15: riwayat singkat per percakapan buat MessagingStyle
    // — isi notifikasi ditumpuk (maks 6 pesan terakhir pengirim
    // itu), dibersihkan pas percakapannya dibuka.
    private val msgNotifHistory = HashMap<String, MutableList<Pair<String, Long>>>()

    // Notifikasi pesan di channel "Pesan d2cat": judul pengirim +
    // cuplikan isi; ketuk → MainActivity dengan extra open_conv →
    // percakapan ITU yang dibuka (bukan sekadar layar utama).
    // v0.3.15 — perbaikan perangkingan shade (laporan user
    // 2026-12-10: "ada chat baru notifnya ada di tengah, bukan di
    // atas"). Kode lama cuma builder polos judul+teks: tanpa
    // setWhen eksplisit, tanpa CATEGORY_MESSAGE, tanpa
    // PRIORITY_HIGH, tanpa MessagingStyle. Postingan ulang dengan
    // id yang sama lalu diperlakukan shade (apalagi HyperOS)
    // sebagai PEMBARUAN SENYAP di tempat: notif pesan baru
    // nongkrong di posisi lamanya di tengah dan tidak meng-alert
    // ulang. Channel-nya sendiri sudah IMPORTANCE_HIGH dan id-nya
    // sudah per-percakapan — yang kurang memang bahan
    // perangkingannya. Sekarang tiap pesan baru diposting dengan
    // when=now, kategori pesan, prioritas tinggi, alert di setiap
    // pesan (onlyAlertOnce=false eksplisit), dan MessagingStyle
    // ber-timestamp pesan aslinya (ts server dari frame chat).
    // v0.3.17: postingnya sekarang di channel BARU "d2cat_msg_v2"
    // yang BERBUNYI meow (bunyi channel = res/raw/meow.wav) —
    // bahan perangkingan di atas tidak cukup selama channel-nya
    // bisu, karena shade menurunkan channel bisu ke seksi senyap
    // tanpa peduli isi notifikasinya.
    private fun postMsgNotification(from: String, snippet: String, msgTs: Long) {
        val intent = Intent(this, MainActivity::class.java).apply {
            addFlags(
                Intent.FLAG_ACTIVITY_NEW_TASK or
                    Intent.FLAG_ACTIVITY_CLEAR_TOP or
                    Intent.FLAG_ACTIVITY_SINGLE_TOP
            )
            putExtra("open_conv", from)
        }
        val id = msgNotifId(from)
        val pi = PendingIntent.getActivity(
            this, id, intent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val now = System.currentTimeMillis()
        val ts = if (msgTs in 1..now + 300000) msgTs else now
        val key = from.trim().trimStart('@').lowercase()
        val hist = synchronized(msgNotifHistory) {
            val l = msgNotifHistory.getOrPut(key) { mutableListOf() }
            l.add(snippet to ts)
            while (l.size > 6) l.removeAt(0)
            l.toList()
        }
        val builder = Notification.Builder(this, MSG_CHANNEL_ID)
            .setSmallIcon(android.R.drawable.stat_notify_chat)
            .setContentTitle("@" + from)
            .setContentText(snippet)
            .setContentIntent(pi)
            .setAutoCancel(true)
            .setWhen(now)
            .setShowWhen(true)
            .setCategory(Notification.CATEGORY_MESSAGE)
            .setPriority(Notification.PRIORITY_HIGH)
            .setOnlyAlertOnce(false)
        if (Build.VERSION.SDK_INT >= 28) {
            val sender = Person.Builder().setName("@" + from).build()
            val style = Notification.MessagingStyle(
                Person.Builder().setName("Kamu").build()
            ).setConversationTitle("@" + from)
            hist.forEach { (text, t) -> style.addMessage(text, t, sender) }
            builder.setStyle(style)
        } else {
            @Suppress("DEPRECATION")
            val style = Notification.MessagingStyle("Kamu")
            hist.forEach { (text, t) -> style.addMessage(text, t, "@" + from) }
            builder.setStyle(style)
        }
        val notif = builder.build()
        try {
            getSystemService(NotificationManager::class.java)?.notify(id, notif)
            D2Log.add("CHAT", "notifikasi pesan dari @" + from + " diposting (id=" + id + ", channel=" + MSG_CHANNEL_ID + " bunyi-meow, when=now, MessagingStyle " + hist.size + " pesan)")
        } catch (e: Exception) {
            D2Log.add("CHAT", "notifikasi pesan GAGAL diposting: " + (e.message ?: e.javaClass.simpleName))
        }
    }

    // Dipanggil activity pas sebuah percakapan dibuka: notifikasi
    // pesan percakapan itu sudah tidak relevan.
    fun cancelMsgNotification(peer: String) {
        synchronized(msgNotifHistory) {
            msgNotifHistory.remove(peer.trim().trimStart('@').lowercase())
        }
        try { getSystemService(NotificationManager::class.java)?.cancel(msgNotifId(peer)) }
        catch (e: Exception) { /* abaikan */ }
    }
}

// ===== v0.3.17: D2FileProvider — penyedia berkas lokal =====
// Pengganti androidx.core.content.FileProvider (proyek ini TANPA
// androidx, jadi kelas androidx tidak tersedia). Polanya sama
// persis: URI content://com.dfathu.d2cat.files/<root>/<path>,
// root-rootnya dibaca dari res/xml/file_paths.xml (yang dirujuk
// meta-data android.support.FILE_PROVIDER_PATHS di manifest), dan
// setiap berkas yang dilayani divalidasi kanonis supaya tidak
// bisa keluar dari root-nya (anti path-traversal). Pemakai
// pertamanya: membagikan APK unduhan ke pemasang sistem
// (fireInstallIntent di MainActivity).
class D2FileProvider : ContentProvider() {

    companion object {
        const val AUTHORITY = "com.dfathu.d2cat.files"

        // Pasangan (nama-root, direktori) dari file_paths.xml.
        fun roots(ctx: Context): List<Pair<String, File>> {
            val out = mutableListOf<Pair<String, File>>()
            try {
                val resId = ctx.resources.getIdentifier("file_paths", "xml", ctx.packageName)
                if (resId == 0) return out
                val parser = ctx.resources.getXml(resId)
                var ev = parser.eventType
                while (ev != XmlPullParser.END_DOCUMENT) {
                    if (ev == XmlPullParser.START_TAG && parser.name.endsWith("-path")) {
                        val name = parser.getAttributeValue(null, "name")
                        val path = parser.getAttributeValue(null, "path") ?: "."
                        val base: File? = when (parser.name) {
                            "files-path" -> ctx.filesDir
                            "cache-path" -> ctx.cacheDir
                            "external-files-path" -> ctx.getExternalFilesDir(null)
                            "external-path" -> Environment.getExternalStorageDirectory()
                            else -> null
                        }
                        if (name != null && base != null) out.add(name to File(base, path))
                    }
                    ev = parser.next()
                }
            } catch (e: Exception) { /* root kosong → uriForFile null */ }
            return out
        }

        // content:// URI buat sebuah berkas lokal, atau null kalau
        // berkasnya di luar semua root file_paths.xml.
        fun uriForFile(ctx: Context, file: File): Uri? {
            val canon = try { file.canonicalFile } catch (e: Exception) { return null }
            var bestTag: String? = null
            var bestBase: File? = null
            for ((tag, baseDir) in roots(ctx)) {
                val b = try { baseDir.canonicalFile } catch (e: Exception) { continue }
                if (canon.path.startsWith(b.path + File.separator)) {
                    if (bestBase == null || b.path.length > bestBase.path.length) {
                        bestTag = tag; bestBase = b
                    }
                }
            }
            val tag = bestTag ?: return null
            val base = bestBase ?: return null
            val rel = canon.path.substring(base.path.length + 1)
            val b = Uri.Builder().scheme("content").authority(AUTHORITY).appendPath(tag)
            rel.split(File.separatorChar).forEach { seg -> if (seg.isNotEmpty()) b.appendPath(seg) }
            return b.build()
        }
    }

    override fun onCreate(): Boolean = true

    // URI → berkas, dengan validasi kanonis anti-traversal.
    private fun fileFor(uri: Uri): File {
        val ctx = context ?: throw FileNotFoundException("provider tanpa context")
        val segs = uri.pathSegments
        if (segs.size < 2) throw FileNotFoundException("uri tidak lengkap: " + uri)
        val baseDir = roots(ctx).firstOrNull { it.first == segs[0] }?.second
            ?: throw FileNotFoundException("root tidak dikenal: " + segs[0])
        val base = baseDir.canonicalFile
        val f = File(base, segs.drop(1).joinToString(File.separator)).canonicalFile
        if (!f.path.startsWith(base.path + File.separator)) {
            throw FileNotFoundException("di luar root: " + uri)
        }
        if (!f.isFile) throw FileNotFoundException("bukan berkas: " + uri)
        return f
    }

    override fun openFile(uri: Uri, mode: String): ParcelFileDescriptor {
        if (!mode.contains('r')) throw FileNotFoundException("mode tulis tidak didukung")
        return ParcelFileDescriptor.open(fileFor(uri), ParcelFileDescriptor.MODE_READ_ONLY)
    }

    override fun getType(uri: Uri): String? {
        val ext = uri.lastPathSegment?.substringAfterLast('.', "")?.lowercase() ?: ""
        return MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext)
    }

    override fun query(
        uri: Uri, projection: Array<String>?, selection: String?,
        selectionArgs: Array<String>?, sortOrder: String?
    ): Cursor? {
        val f = try { fileFor(uri) } catch (e: Exception) { return null }
        val cols = projection ?: arrayOf(OpenableColumns.DISPLAY_NAME, OpenableColumns.SIZE)
        val cursor = MatrixCursor(cols)
        val row = cols.map { col ->
            when (col) {
                OpenableColumns.DISPLAY_NAME -> f.name as Any
                OpenableColumns.SIZE -> f.length() as Any
                else -> null
            }
        }
        cursor.addRow(row.toTypedArray())
        return cursor
    }

    override fun insert(uri: Uri, values: ContentValues?): Uri? =
        throw UnsupportedOperationException("provider baca-saja")

    override fun delete(uri: Uri, selection: String?, selectionArgs: Array<String>?): Int = 0

    override fun update(
        uri: Uri, values: ContentValues?, selection: String?, selectionArgs: Array<String>?
    ): Int = 0
}
