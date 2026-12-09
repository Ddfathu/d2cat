# vps-relay — self-hosted coturn for d2cat

Why this exists: Cloudflare Workers cannot open connections to Cloudflare's
own anycast TURN addresses, and some client paths (a VLESS tunnel phone) have
UDP fully dead — so d2cat also runs its own coturn on the user's VPS and the
Worker hands out credentials for both. The public, working coturn path is:

```
turns:turn.vpnku.de5.net:443?transport=tcp
```

## Pieces

| File | Live location | Role |
|---|---|---|
| `turnserver.conf` | `/etc/turnserver.conf` | coturn 4.6.1, systemd service `coturn`, realm `d2cat` |
| `nginx-stream-d2cat.conf` | appended to `/etc/nginx/nginx.conf` | SNI routing on :443 |

## How traffic flows

1. nginx listens on 443 and peeks at the TLS SNI (`ssl_preread`).
2. SNI `turn.vpnku.de5.net` → proxied to coturn's TLS listener on
   `127.0.0.1:5349`. Any other SNI → the pre-existing panel HTTPS on
   `127.0.0.1:8444` (untouched by d2cat).
3. coturn terminates TURNS itself with the Let's Encrypt certificate for
   `turn.vpnku.de5.net` (copied to `/etc/turnserver/fullchain.pem` +
   `privkey.pem`; renew/re-copy on cert rotation).

coturn also listens on UDP/TCP 3478 and TLS/DTLS 5349 directly, **but the AWS
security group blocks 3478/5349 from the public internet** — those listeners
are inert from outside unless the SG is opened. Relay ports on the VPS:
49152–49252. Verified live allocation via the TURNS/443 path (2026-12-09).

Known topology limit: coturn↔coturn candidate pairs do not connect when both
endpoints share one public IP; Cloudflare TURN legs carry those calls.

## Credentials (TURN REST)

coturn runs with `use-auth-secret` + `static-auth-secret`. There are no
per-user passwords on the server. The d2cat Worker mints time-limited
credentials per `/api/turn` request:

- username = `<expiry-unix-seconds>:<d2cat-username>`
- credential = base64(HMAC-SHA1(COTURN_SECRET, username)), valid 1 hour

The shared secret exists in exactly two places: `/etc/turnserver.conf` on the
VPS and the Worker/Pages secret `COTURN_SECRET`. In this repo it is the
placeholder `<COTURN_SECRET>` — by design.

## Setup sketch (from scratch)

```bash
sudo apt install coturn nginx libnginx-mod-stream
# place turnserver.conf at /etc/turnserver.conf, fill in the real secret
# obtain a cert for turn.vpnku.de5.net, copy fullchain/privkey to /etc/turnserver/
# append nginx-stream-d2cat.conf to /etc/nginx/nginx.conf
sudo systemctl enable --now coturn
sudo nginx -t && sudo systemctl reload nginx
# AWS SG: allow inbound 443 (already open for the panel); 3478/5349 optional
```
