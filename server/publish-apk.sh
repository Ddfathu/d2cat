#!/usr/bin/env bash
# publish-apk.sh — upload (ulang) APK d2cat ke KV biar bisa diunduh
# dari https://d2cat.pages.dev/download/d2cat.apk (banner di klien
# web menaut ke rute itu). Satu langkah buat rilis versi berikutnya:
#
#   ./publish-apk.sh                 # APK terbaru di ../app + versi dari nama file
#   ./publish-apk.sh ../app/d2cat-v0.3.18.apk 0.3.18
#
# Yang ditulis ke KV namespace d2cat-media (binding MEDIA):
#   app/d2cat.apk   → biner APK apa adanya
#   app/d2cat.json  → {version, size, sha256, uploaded} (metadata)
#
# Kredensial: Global API Key Cloudflare — $CF_ACCOUNT_ID dan
# $CF_AUTH_EMAIL wajib di-set, key dibaca dari file $CF_KEY_FILE.
# Nilai key tidak pernah dicetak. (Salinan repo disanitasi.)
set -euo pipefail

ACCOUNT_ID="${CF_ACCOUNT_ID:?set CF_ACCOUNT_ID}"
KV_ID="134dc10260b746cd9222105b9bb6dfb8"   # d2cat-media
EMAIL="${CF_AUTH_EMAIL:?set CF_AUTH_EMAIL}"
KEY_FILE="${CF_KEY_FILE:?set CF_KEY_FILE}"
KEY="$(cat "$KEY_FILE")"
API="https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/storage/kv/namespaces/$KV_ID/values"

APK="${1:-}"
if [ -z "$APK" ]; then
  APK="$(ls -t "$(dirname "$0")/../app"/d2cat-v*.apk | head -1)"
fi
VERSION="${2:-}"
if [ -z "$VERSION" ]; then
  VERSION="$(basename "$APK" | sed -E 's/^d2cat-v(.*)\.apk$/\1/')"
fi
SIZE="$(stat -c%s "$APK")"
SHA="$(sha256sum "$APK" | cut -d' ' -f1)"
UPLOADED="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "APK: $APK (version=$VERSION size=$SIZE sha256=$SHA)"

echo "→ PUT app/d2cat.apk"
curl -sS -X PUT "$API/app%2Fd2cat.apk" \
  -H "X-Auth-Email: $EMAIL" -H "X-Auth-Key: $KEY" \
  -H "Content-Type: application/vnd.android.package-archive" \
  --data-binary @"$APK" | grep -q '"success":true' || { echo "PUT apk GAGAL"; exit 1; }

META="{\"version\":\"$VERSION\",\"size\":$SIZE,\"sha256\":\"$SHA\",\"uploaded\":\"$UPLOADED\"}"
echo "→ PUT app/d2cat.json: $META"
curl -sS -X PUT "$API/app%2Fd2cat.json" \
  -H "X-Auth-Email: $EMAIL" -H "X-Auth-Key: $KEY" \
  -H "Content-Type: application/json" \
  --data "$META" | grep -q '"success":true' || { echo "PUT metadata GAGAL"; exit 1; }

echo "→ verifikasi metadata dari KV:"
curl -sS "$API/app%2Fd2cat.json" -H "X-Auth-Email: $EMAIL" -H "X-Auth-Key: $KEY"
echo
echo "Selesai. Cek biner: curl -s https://d2cat.pages.dev/download/d2cat.apk | sha256sum  (harus $SHA)"
