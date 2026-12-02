// Fetch and verify the two external inputs into the cache (default <tmpdir>/regional-guest-cli,
// override with GUEST_CLI_CACHE). This is the only step that uses the network; run.mjs is offline.
// Usage: node prepare.mjs   (needs guest-shell's `npm ci` for unkernel's fetchDistro)
import { createHash } from "node:crypto";
import { createReadStream, createWriteStream, existsSync, mkdirSync, renameSync, rmSync, statSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { fileURLToPath } from "node:url";
import { createGunzip } from "node:zlib";
import { ALPINE, CLAUDE, cacheDir, claudePath } from "./pins.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const dir = cacheDir();
mkdirSync(dir, { recursive: true });

async function hashFile(path, algo, encoding = "hex") {
  const h = createHash(algo);
  for await (const c of createReadStream(path)) h.update(c);
  return h.digest(encoding);
}
function check(what, got, want) {
  if (got !== want) throw new Error(`${what}: got ${got}, pinned ${want}`);
}

// Stream one regular-file member out of a gzipped ustar archive (npm tarballs are plain ustar).
async function extractMember(tgz, member, out) {
  const ws = createWriteStream(out, { mode: 0o755 });
  let buf = Buffer.alloc(0), left = 0, pad = 0, take = false, found = false;
  for await (const chunk of createReadStream(tgz).pipe(createGunzip())) {
    buf = buf.length ? Buffer.concat([buf, chunk]) : chunk;
    for (;;) {
      if (left > 0) {
        const n = Math.min(left, buf.length);
        if (n === 0) break;
        if (take && !ws.write(buf.subarray(0, n))) await new Promise((r) => ws.once("drain", r));
        buf = buf.subarray(n); left -= n;
        if (left > 0) break;
      }
      if (pad > 0) { const n = Math.min(pad, buf.length); buf = buf.subarray(n); pad -= n; if (pad > 0) break; }
      if (buf.length < 512) break;
      const hdr = buf.subarray(0, 512); buf = buf.subarray(512);
      if (hdr.every((b) => b === 0)) { left = 0; continue; }
      const str = (o, n) => hdr.subarray(o, o + n).toString("utf8").replace(/\0.*$/s, "");
      const name = (str(345, 155) ? str(345, 155) + "/" : "") + str(0, 100);
      const size = parseInt(str(124, 12).trim() || "0", 8);
      const type = str(156, 1) || "0";
      take = type === "0" && name === member;
      if (take) found = true;
      left = size; pad = (512 - (size % 512)) % 512;
      if (size === 0) take = false;
    }
  }
  await new Promise((r, j) => ws.end((e) => (e ? j(e) : r())));
  if (!found) throw new Error(`${member} not in ${tgz}`);
}

async function prepareClaude() {
  const bin = claudePath(dir);
  if (existsSync(bin) && statSync(bin).size === CLAUDE.size && (await hashFile(bin, "sha256")) === CLAUDE.sha256)
    return { path: bin, cached: true };
  const tgz = join(dir, `claude-${CLAUDE.version}.tgz.part`);
  const res = await fetch(CLAUDE.url, { redirect: "error" });
  if (!res.ok) throw new Error(`npm registry: HTTP ${res.status}`);
  await pipeline(Readable.fromWeb(res.body), createWriteStream(tgz));
  check("tarball integrity", `sha512-${await hashFile(tgz, "sha512", "base64")}`, CLAUDE.integrity);
  const tmp = `${bin}.part`;
  await extractMember(tgz, CLAUDE.member, tmp);
  rmSync(tgz);
  check("claude size", statSync(tmp).size, CLAUDE.size);
  check("claude sha256", await hashFile(tmp, "sha256"), CLAUDE.sha256);
  renameSync(tmp, bin);
  return { path: bin, cached: false };
}

async function prepareAlpine() {
  const require = createRequire(join(here, "../../guest-shell/package.json"));
  const pkg = require("unkernel/package.json");
  check("guest-shell unkernel", pkg.version, ALPINE.unkernel);
  const { fetchDistro } = await import(require.resolve("unkernel"));
  const path = await fetchDistro("alpine", { cacheDir: dir, local: false });
  check("alpine size", statSync(path).size, ALPINE.size);
  check("alpine sha256", await hashFile(path, "sha256"), ALPINE.sha256);
  return { path };
}

try {
  const claude = await prepareClaude();
  const alpine = await prepareAlpine();
  console.log(JSON.stringify({ cache: dir, claude: { version: CLAUDE.version, ...claude }, alpine: { image: ALPINE.image, ...alpine } }));
} catch (e) {
  console.error(`prepare failed: ${e.message}`);
  process.exit(1);
}
