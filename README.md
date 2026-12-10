# d2cat

A WhatsApp-like chat + voice/video call app that runs entirely on Cloudflare
— no phone numbers, no VPS needed for the core service. Accounts are
**username + email + password**; people find each other by `@username`.

- Live: https://d2cat.pages.dev (web client + API + WebSocket `wss://d2cat.pages.dev/ws`)
- Android: package `com.dfathu.d2cat`, pure Kotlin, no androidx, no native deps
- This snapshot: **v0.3.19** (versionCode 22), 2026-12-10

## Features

- Chat home with persistent conversations, unread + missed-call badges
- WhatsApp-style ticks driven by real server receipts (queued ✓ / delivered
  ✓✓ / read blue ✓✓ / failed ⚠️ with tap-to-retry), offline queue on the server
- Long-press message actions: copy, edit (own, with "diedit" marker),
  delete (own = delete-for-everyone, with WA-style placeholders)
- Photo/video/file sending up to 16 MB with captions; photos land in the
  gallery, files in Downloads
- Voice/video calls (WebRTC in a WebView) with WhatsApp-style call screens
- Missed-call records written by the server (35 s ring timeout), including
  for callees who were offline
- Message notifications + a synthesized cat-meow sound, "tuuut tuut"
  ringback, meow-meow incoming ringtone
- WhatsApp-style staged signup (welcome → full name → username → email →
  password), display names, and a phonebook that only saves registered users
- Dark/light theme, camera flip, APK install permission (APKs sent in chat
  can be installed), web client matching the APK with an APK download banner
- **Paksa Relay (TCP)** switch: strict relay-only mode whose TURN list is
  filtered to TCP/TLS legs only — for networks where UDP is dead

## Architecture

```
Android app (Kotlin) ──WSS──┐
                            ├──► Cloudflare Pages (page + web client)
Web client (same origin) ───┘         │  Durable Objects (script_name: d2cat)
                                      ├─ Hub      — presence, chat routing,
                                      │             offline queue, call
                                      │             signaling + call sessions
                                      └─ Accounts — users, salted SHA-256
                                                    password hashes, sessions
Media files ──► KV namespace "d2cat-media" (binding MEDIA)
Calls ──► WebRTC; ICE servers minted per-request by GET /api/turn:
          Cloudflare TURN + self-hosted coturn (see vps-relay/)
```

The plain Worker route for this account returned Error 1101 on every path,
so the identical code ships as a **Pages project** plus a **companion Worker**
that hosts the Durable Object classes (`script_name: "d2cat"` in
`pages/wrangler.toml`). A deploy is therefore two steps and
`server/worker.js` and `pages/_worker.js` must stay byte-identical.

Signaling, chat and presence ride one hand-written WebSocket protocol
(hibernating Durable Object). Calls add a second media socket per call.
Server-side call sessions give honest missed/declined records; media
downloads use HMAC-signed URLs (24 h) that the clients can re-mint.

### TURN

`GET /api/turn` (session-authenticated) returns Cloudflare TURN entries
(1 h credentials from the Cloudflare API) plus the self-hosted coturn entry
`turns:turn.vpnku.de5.net:443?transport=tcp` with TURN-REST credentials
minted against `COTURN_SECRET`. See `vps-relay/README.md` for the coturn +
nginx SNI setup on the VPS.

## Layout

| Path | What |
|---|---|
| `server/worker.js` | the whole server + web client (single file) |
| `server/publish-apk.sh` | publishes the APK to KV for the web download banner (sanitized copy — set `CF_ACCOUNT_ID`/`CF_AUTH_EMAIL`/`CF_KEY_FILE`) |
| `server/wrangler.toml` | Worker config (DO bindings, KV) |
| `pages/_worker.js` | byte-identical deploy copy for Pages |
| `pages/wrangler.toml` | Pages config (DO `script_name`, KV) |
| `app/` | Android app: `src/MainActivity.kt`, `assets/call.html`, manifest, `build-local.sh` |
| `app/tools/make_meow.py` | generates `app/assets/meow.wav` (binary not committed) |
| `test/` | protocol suites, page harness, RTC repros, Kotlin WS harnesses |
| `vps-relay/` | coturn + nginx config for the self-hosted TURN relay |

## Build the APK

No Gradle: `app/build-local.sh` runs the manual aapt2 → kotlinc → d8 →
zipalign → apksigner pipeline (expects an Android toolchain under
`~/android-toolchain/`). First generate the notification sound:

```bash
python3 app/tools/make_meow.py        # writes app/assets/meow.wav
cp app/assets/meow.wav app/res/raw/meow.wav   # notification-channel sound
```

Signing uses your own keystore — set `KEYSTORE` in `build-local.sh` and
replace the `<KEYSTORE_PASSWORD>` placeholders with your keystore password
(the committed copy is sanitized on purpose).

## Deploy the server

1. Create the KV namespace `d2cat-media` and put its id in both
   `wrangler.toml` files.
2. Set the secrets (below) on both the Pages project and the companion
   Worker.
3. Deploy the companion Worker (hosts the DO classes), then deploy Pages.

## Required secrets (names only — set via wrangler/Pages secrets)

| Name | Used for |
|---|---|
| `COTURN_SECRET` | minting TURN-REST credentials for the VPS coturn |
| `TURN_KEY_ID` | Cloudflare TURN key id |
| `TURN_API_TOKEN` | Cloudflare API token that mints TURN credentials |
| `MEDIA_SIGN_SECRET` | HMAC key for signed media download URLs (a dev fallback exists in code — always set this in production) |

Not in this repo, by design: the Android signing keystore and its password,
the Cloudflare Global API Key, the real coturn shared secret, and all build
outputs (APKs, jars, `node_modules`, `.wrangler` state).

## Tests

- `test/proto-test.cjs` — protocol suite (local Miniflare + live modes)
- `test/page-harness.cjs` — DOM harness for the web client / call page
- `test/apk-shape-test.cjs` — replays the APK's exact frame shapes live
- `test/install-static-test.cjs` / `test/notif-static-test.cjs` — static
  checks for the install permission and notification channel
- `test/rtc-*.cjs` — real-Chromium call repros (connectivity + media bytes)
- `test/wsclient-harness/` — JVM harnesses for the Kotlin WebSocket client
