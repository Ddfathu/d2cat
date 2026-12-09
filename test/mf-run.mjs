// Local Miniflare (real workerd) runner: serves the d2cat worker on
// 127.0.0.1:8791, then runs the protocol test against it.
import { Miniflare } from "/home/hatch/workspace/cfwv2ray-fix/test-blank/node_modules/miniflare/dist/src/index.js";
import { spawn } from "node:child_process";

import { readFileSync } from "node:fs";
const mf = new Miniflare({
  modules: true,
  script: readFileSync("/home/hatch/workspace/wacall/server/worker.js", "utf8"),
  compatibilityDate: "2025-09-23",
  durableObjects: { HUB: "Hub", ACCOUNTS: "Accounts" },
  kvNamespaces: { MEDIA: "d2cat-media-test" },
  host: "127.0.0.1",
  port: 8791,
});
const url = await mf.ready;
console.log("miniflare ready at", url.toString());

const child = spawn("node", ["/home/hatch/workspace/wacall/test/proto-test.cjs", "ws://127.0.0.1:8791"], {
  stdio: "inherit",
  env: { ...process.env, D2CAT_PRUNE_MS: "4000", D2CAT_TEST_PRUNE: "1", D2CAT_RING_MS: "3000" },
});
const code = await new Promise((res) => child.on("close", res));
await mf.dispose();
process.exit(code || 0);
