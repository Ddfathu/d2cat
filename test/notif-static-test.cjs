// notif-static-test.cjs — cek statis parameter posting notifikasi
// pesan di MainActivity.kt (v0.3.15; diperluas v0.3.17). Notifikasi
// Android tidak bisa dijalankan di JVM harness, jadi yang
// dibuktikan di sini adalah bahan perangkingan shade yang WAJIB
// ada di kode posting: channel pesan IMPORTANCE_HIGH, when=now
// eksplisit, CATEGORY_MESSAGE, PRIORITY_HIGH, onlyAlertOnce=false,
// MessagingStyle ber-timestamp pesan, id per-percakapan — dan
// bahwa notifikasi foreground-service TIDAK ikut berubah.
// v0.3.17: channel pesan BARU "d2cat_msg_v2" yang BERBUNYI meow
// (res/raw/meow.wav sebagai android.resource Uri) — channel lama
// yang bisu terbukti diturunkan shade ke seksi senyap walau semua
// bahan di atas lengkap; channel lama dihapus, dan putar meow
// manual di jalur notifikasi dicabut (sistem yang memutarnya).
const fs = require("fs");
const src = fs.readFileSync("/home/hatch/workspace/wacall/app/src/MainActivity.kt", "utf8");
let failures = 0;
function ok(cond, label) {
  console.log((cond ? "PASS" : "FAIL") + "  " + label);
  if (!cond) failures++;
}
function region(startMarker, endMarker) {
  const i = src.indexOf(startMarker);
  if (i < 0) return "";
  const j = src.indexOf(endMarker, i + startMarker.length);
  return src.slice(i, j < 0 ? undefined : j);
}

const post = region("private fun postMsgNotification", "// Dipanggil activity pas sebuah percakapan dibuka");
ok(post.length > 0, "NOTIF: postMsgNotification ketemu");
ok(post.includes(".setWhen(now)"), "NOTIF: when=now eksplisit di tiap posting");
ok(post.includes("Notification.CATEGORY_MESSAGE"), "NOTIF: CATEGORY_MESSAGE terpasang");
ok(post.includes("Notification.PRIORITY_HIGH"), "NOTIF: PRIORITY_HIGH terpasang");
ok(post.includes(".setOnlyAlertOnce(false)"), "NOTIF: onlyAlertOnce=false (alert di setiap pesan baru)");
ok(post.includes("Notification.MessagingStyle"), "NOTIF: MessagingStyle dipakai");
ok(post.includes("msgTs"), "NOTIF: timestamp pesan (ts server) mengalir ke MessagingStyle");
ok(post.includes("MSG_CHANNEL_ID"), "NOTIF: posting di channel pesan");

const chan = region("channel notifikasi pesan BARU", "nm?.createNotificationChannel(msgCh)");
ok(chan.includes("IMPORTANCE_HIGH"), "NOTIF: channel pesan IMPORTANCE_HIGH");
ok(src.includes("const val MSG_CHANNEL_ID = \"d2cat_msg_v2\""), "NOTIF: channel pesan BARU d2cat_msg_v2 (v0.3.17)");
ok(chan.includes("android.resource://"), "NOTIF: bunyi channel = Uri android.resource (meow res/raw)");
ok(chan.includes("USAGE_NOTIFICATION"), "NOTIF: atribut bunyi channel USAGE_NOTIFICATION");
ok(!chan.includes("msgCh.setSound(null"), "NOTIF: channel pesan TIDAK bisu lagi (akar demosi shade dicabut)");
ok(src.includes("const val OLD_MSG_CHANNEL_ID = \"d2cat-msg\""), "NOTIF: id channel lama tercatat buat migrasi");
ok(src.includes("deleteNotificationChannel(OLD_MSG_CHANNEL_ID)"), "NOTIF: channel lama bisu dihapus pas pembuatan channel baru");
ok(fs.existsSync("/home/hatch/workspace/wacall/app/res/raw/meow.wav"), "NOTIF: res/raw/meow.wav ada (sumber bunyi channel)");

ok(src.includes("3000 + (peer.trim()"), "NOTIF: id notifikasi per-percakapan (msgNotifId)");

const fg = region("private fun startFg", "fun connect(");
ok(fg.includes("Notification.Builder(this, CHANNEL_ID)"), "NOTIF: notifikasi foreground-service tetap di channel-nya sendiri (tidak disentuh)");
ok(!fg.includes("MSG_CHANNEL_ID"), "NOTIF: foreground-service tidak pindah ke channel pesan");

ok(src.includes("postMsgNotification(from, snippet, m.optLong(\"ts\", 0L))"),
  "NOTIF: maybeNotifyChat meneruskan ts frame chat ke posting");
const notify = region("private fun maybeNotifyChat", "private fun msgNotifId");
ok(notify.length > 0 && !notify.includes("playMeowOnce"),
  "NOTIF: jalur notifikasi TANPA putar meow manual (bunyi dari channel, tidak dobel)");
ok(!src.includes("playMeowOnce"), "NOTIF: playMeowOnce sudah dicabut dari kode");
ok(src.includes("startRingtone()") && src.includes("ringtone meow MULAI"),
  "NOTIF: ringtone meow panggilan masuk tetap ada (jalur panggilan tidak disentuh)");

console.log(failures === 0 ? "\nALL NOTIF STATIC TESTS PASSED" : "\n" + failures + " NOTIF STATIC TEST(S) FAILED");
process.exit(failures === 0 ? 0 : 1);
