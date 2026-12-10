// install-static-test.cjs — cek statis alur pasang APK dari dalam
// d2cat (v0.3.17). Izin unknown-apps + PackageInstaller adalah
// perilaku Android yang tidak bisa dijalankan di JVM harness, jadi
// yang dibuktikan di sini adalah bahan wajibnya di kode/manifest:
// izin REQUEST_INSTALL_PACKAGES terdaftar, provider berkas lokal
// terdeklarasi + file_paths, dan — yang paling penting — cabang
// APK di openMedia memeriksa canRequestPackageInstalls() SEBELUM
// membuka prompt pasang (intent pasang hanya ada di fireInstallIntent
// yang terpanggil sesudah izin lolos / sesudah balik dari Settings).
const fs = require("fs");
const kt = fs.readFileSync("/home/hatch/workspace/wacall/app/src/MainActivity.kt", "utf8");
const manifest = fs.readFileSync("/home/hatch/workspace/wacall/app/AndroidManifest.xml", "utf8");
const pathsXml = fs.existsSync("/home/hatch/workspace/wacall/app/res/xml/file_paths.xml")
  ? fs.readFileSync("/home/hatch/workspace/wacall/app/res/xml/file_paths.xml", "utf8") : "";
let failures = 0;
function ok(cond, label) {
  console.log((cond ? "PASS" : "FAIL") + "  " + label);
  if (!cond) failures++;
}
function region(src, startMarker, endMarker) {
  const i = src.indexOf(startMarker);
  if (i < 0) return "";
  const j = src.indexOf(endMarker, i + startMarker.length);
  return src.slice(i, j < 0 ? undefined : j);
}

// --- manifest + resource ---
ok(manifest.includes("android.permission.REQUEST_INSTALL_PACKAGES"),
  "INSTALL: izin REQUEST_INSTALL_PACKAGES terdaftar di manifest");
ok(manifest.includes("android:name=\".D2FileProvider\""),
  "INSTALL: provider D2FileProvider terdeklarasi di manifest");
ok(manifest.includes("com.dfathu.d2cat.files"),
  "INSTALL: authorities provider com.dfathu.d2cat.files");
ok(manifest.includes("android.support.FILE_PROVIDER_PATHS") && manifest.includes("@xml/file_paths"),
  "INSTALL: meta-data FILE_PROVIDER_PATHS menunjuk @xml/file_paths");
ok(pathsXml.includes("<cache-path") && pathsXml.includes("media/"),
  "INSTALL: file_paths memuat root cache media (tempat unduhan APK)");
ok(pathsXml.includes("<external-path") && pathsXml.includes("Download/"),
  "INSTALL: file_paths memuat root folder Download publik");

// --- deteksi + cabang APK di openMedia ---
ok(kt.includes("m.mediaName.lowercase().endsWith(\".apk\")"),
  "INSTALL: deteksi APK dari ekstensi nama berkas");
ok(kt.includes("m.mediaMime == \"application/vnd.android.package-archive\""),
  "INSTALL: deteksi APK dari mime paket Android");
const open = region(kt, "private fun openMedia", "private fun isApkFile");
ok(open.includes("isApkFile(m)") && open.includes("maybeInstallApk(f)"),
  "INSTALL: openMedia mengarahkan berkas APK ke jalur pasang");
ok(open.indexOf("maybeInstallApk(f)") > open.indexOf("saveToDownloads(f, m)"),
  "INSTALL: APK tetap disalin ke folder Download dulu (perilaku v0.3.x utuh)");

// --- urutan izin: cek dulu, Settings, baru prompt pasang ---
const maybe = region(kt, "private fun maybeInstallApk", "private fun fireInstallIntent");
ok(maybe.length > 0, "INSTALL: maybeInstallApk ketemu");
const iCheck = maybe.indexOf("canRequestPackageInstalls()");
const iSettings = maybe.indexOf("Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES");
ok(iCheck >= 0 && iSettings > iCheck,
  "INSTALL: canRequestPackageInstalls() diperiksa SEBELUM intent Settings izin");
ok(maybe.includes("Izinkan d2cat memasang APK ya"),
  "INSTALL: toast penjelasan Bahasa Indonesia sebelum dilempar ke Settings");
ok(maybe.includes("pendingInstallFile = f") && maybe.includes("pendingInstallAwait = true"),
  "INSTALL: APK tertunda dicatat buat dilanjutkan pas balik dari Settings");
ok(!maybe.includes("Intent(Intent.ACTION_VIEW)"),
  "INSTALL: maybeInstallApk TIDAK membuka prompt pasang sebelum izin lolos");

const fire = region(kt, "private fun fireInstallIntent", "private fun closeMedia()");
ok(fire.length > 0, "INSTALL: fireInstallIntent ketemu");
ok(fire.includes("D2FileProvider.uriForFile"), "INSTALL: prompt pasang memakai content URI D2FileProvider");
ok(fire.includes("application/vnd.android.package-archive"), "INSTALL: mime intent pasang = paket Android");
ok(fire.includes("Intent.FLAG_GRANT_READ_URI_PERMISSION"), "INSTALL: grant baca URI ke pemasang sistem");
ok(!fire.includes("ACTION_MANAGE_UNKNOWN_APP_SOURCES"),
  "INSTALL: fireInstallIntent murni prompt pasang (tanpa jalur Settings)");

// --- lanjut otomatis pas balik dari Settings ---
const resume = region(kt, "override fun onResume()", "override fun onPause()");
ok(resume.includes("pendingInstallAwait") && resume.includes("canRequestPackageInstalls()") &&
   resume.includes("fireInstallIntent(pf)"),
  "INSTALL: onResume melanjutkan prompt pasang sesudah izin aktif");

// --- provider: validasi anti-traversal ---
const prov = kt.slice(Math.max(0, kt.indexOf("class D2FileProvider : ContentProvider()")));
ok(prov.length > 0, "INSTALL: class D2FileProvider ada");
ok(prov.includes("canonicalFile") && prov.includes("startsWith(base.path"),
  "INSTALL: provider memvalidasi path kanonis di dalam root (anti-traversal)");
ok(prov.includes("ParcelFileDescriptor.MODE_READ_ONLY"),
  "INSTALL: provider baca-saja (MODE_READ_ONLY)");

console.log(failures === 0 ? "\nALL INSTALL STATIC TESTS PASSED" : "\n" + failures + " INSTALL STATIC TEST(S) FAILED");
process.exit(failures === 0 ? 0 : 1);
