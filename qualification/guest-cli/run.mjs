// Run the pinned Linux Claude Code in a disposable Unkernel guest (Alpine image, uid 1000)
// against a scripted synthetic Anthropic Messages peer, and check one Read -> Write round trip on a
// tiny in-memory /work. The peer runs in this process with no listening socket; the guest's whole
// network is one name -> one address:80 -> that peer. Live mode replaces the synthetic peer with a credential-holding HTTPS relay.
// Prints one JSON report; exit 0 iff every check passed. Run via ./guest-cli (after prepare.mjs).
import { createHash, randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import http from "node:http";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { duplexPair } from "node:stream";
import { fileURLToPath } from "node:url";
import { messagesRelay } from "./relay.mjs";
import { ALPINE, CLAUDE, cacheDir, claudePath } from "./pins.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const arg = (name, dflt) => Number(process.argv.find((a) => a.startsWith(`--${name}=`))?.split("=")[1] ?? dflt);
const MEMORY_MIB = arg("memory-mib", 512), TIMEOUT_MS = arg("timeout-ms", 180_000);
const live = process.argv[2] === "--live";
const userPrompt = live ? process.argv[3] : undefined;
if (live && (process.argv.length > 4 || (userPrompt !== undefined && !userPrompt.trim()))) {
  throw new Error("usage: guest-cli --live [prompt]");
}
const apiKey = live ? readFileSync(0, "utf8").trim() : undefined;
if (live && !apiKey) throw new Error("A host-side Anthropic API key is required");
const dir = cacheDir();
const sha256 = (b) => createHash("sha256").update(b).digest("hex");

const require = createRequire(join(here, "../../guest-shell/package.json"));
const { createKernel, MemoryFs } = await import(require.resolve("unkernel"));
const unkernelVersion = require("unkernel/package.json").version;
const distroPath = join(dir, `v${ALPINE.unkernel}`, "alpine.erofs");
const bin = readFileSync(claudePath(dir));
if (sha256(bin) !== CLAUDE.sha256 || sha256(readFileSync(distroPath)) !== ALPINE.sha256 || unkernelVersion !== ALPINE.unkernel)
  throw new Error("cached inputs do not match pins.mjs; run prepare.mjs");
for (const k of Object.keys(process.env)) delete process.env[k];

// ---- synthetic Messages peer: Read input.txt, Write output.txt from what Read returned, finish ----
const KEY = live ? randomBytes(32).toString("hex") : "synthetic-not-a-credential", HOST = "model.synthetic", ADDR = "10.77.0.1";
const NONCE = `NONCE-${randomBytes(8).toString("hex")}`;
const EXPECTED = `echo ${NONCE}\n`, DONE = "SYNTHETIC-DONE";
const requests = [], refused = [];
const sse = (model, block, delta, stop) => {
  const ev = (type, d) => `event: ${type}\ndata: ${JSON.stringify({ type, ...d })}\n\n`;
  const usage = { input_tokens: 10, output_tokens: 1 };
  return ev("message_start", { message: { id: `msg_syn_${requests.length}`, type: "message", role: "assistant", model, content: [], stop_reason: null, stop_sequence: null, usage } })
    + ev("content_block_start", { index: 0, content_block: block })
    + ev("content_block_delta", { index: 0, delta })
    + ev("content_block_stop", { index: 0 })
    + ev("message_delta", { delta: { stop_reason: stop, stop_sequence: null }, usage: { output_tokens: 5 } })
    + ev("message_stop", {});
};
const text = (model, t) => sse(model, { type: "text", text: "" }, { type: "text_delta", text: t }, "end_turn");
const tool = (model, id, name, input) =>
  sse(model, { type: "tool_use", id, name, input: {} }, { type: "input_json_delta", partial_json: JSON.stringify(input) }, "tool_use");
const flat = (c) => (typeof c === "string" ? c : (c ?? []).map((x) => x.text ?? "").join(""));

function answer(method, path, headers, body) {
  let j = {}; try { j = JSON.parse(body); } catch {}
  const last = j.messages?.at(-1);
  const result = Array.isArray(last?.content) ? last.content.find((c) => c.type === "tool_result") : undefined;
  const names = (j.tools ?? []).map((t) => t.name);
  const rec = { method, path, auth_fake: (headers["x-api-key"] ?? "") === KEY, ua: headers["user-agent"], stream: j.stream, tools: names.length };
  requests.push(rec);
  if (method !== "POST" || !path.startsWith("/v1/messages")) return { status: 404, type: "application/json", body: JSON.stringify({ type: "error", error: { type: "not_found_error", message: "synthetic peer" } }) };
  const m = j.model;
  let out;
  if (!names.includes("Read") || !names.includes("Write")) out = text(m, "synthetic side reply");
  else if (!result) { rec.step = "tool_use Read"; out = tool(m, "toolu_syn_read", "Read", { file_path: "/work/input.txt" }); }
  else if (result.tool_use_id === "toolu_syn_read") {
    rec.read_result = { is_error: !!result.is_error, has_nonce: flat(result.content).includes(NONCE) };
    const seen = /NONCE-[0-9a-f]{16}/.exec(flat(result.content))?.[0];
    rec.step = "tool_use Write";
    out = seen ? tool(m, "toolu_syn_write", "Write", { file_path: "/work/output.txt", content: `echo ${seen}\n` }) : text(m, "READ-FAILED");
  } else if (result.tool_use_id === "toolu_syn_write") {
    rec.write_result = { is_error: !!result.is_error, text: flat(result.content).slice(0, 120) };
    rec.step = "end_turn"; out = text(m, DONE);
  } else out = text(m, "UNEXPECTED-TOOL-RESULT");
  if (!j.stream) return { status: 400, type: "application/json", body: JSON.stringify({ type: "error", error: { type: "invalid_request_error", message: "synthetic peer streams only" } }) };
  return { status: 200, type: "text/event-stream", body: out };
}

const relay = live ? messagesRelay(apiKey, KEY) : undefined;
const peer = relay?.server ?? http.createServer(async (req, res) => {
  const chunks = []; for await (const c of req) chunks.push(c);
  const r = answer(req.method, req.url, req.headers, Buffer.concat(chunks).toString("utf8"));
  res.writeHead(r.status, { "content-type": r.type, "request-id": "req_synthetic" }); res.end(r.body);
});
// The guest's whole network. No host socket is opened: each allowed connection is an in-memory pipe.
const net = {
  async lookup(name) {
    if (name === HOST) return [ADDR];
    refused.push(`dns:${name}`); throw Object.assign(new Error("NXDOMAIN"), { code: "ENOTFOUND" });
  },
  connect(addr, ev) {
    if (addr.host !== ADDR || addr.port !== 80) {
      refused.push(`tcp:${addr.host}:${addr.port}`);
      queueMicrotask(() => ev.onClose(Object.assign(new Error("refused"), { code: "ECONNREFUSED" })));
      return { write() {}, end() {}, destroy() {}, pause() {}, resume() {}, buffered: 0 };
    }
    const [guest, server] = duplexPair();
    let closed = false;
    const close = (e) => { if (!closed) { closed = true; ev.onClose(e); } };
    guest.on("data", (d) => ev.onData(new Uint8Array(d)));
    guest.on("end", () => ev.onEnd());
    guest.on("drain", () => ev.onDrain());
    guest.on("close", () => close(null));
    guest.on("error", (e) => close(e));
    peer.emit("connection", server);
    queueMicrotask(() => ev.onConnect());
    return { write: (d) => guest.write(d), end: () => guest.end(), destroy: () => { closed = true; guest.destroy(); server.destroy(); },
      pause: () => guest.pause(), resume: () => guest.resume(), get buffered() { return guest.writableLength; } };
  },
};

// ---- guest ----
const tools = new MemoryFs();
tools.writeFile("/claude", bin, { mode: 0o755 });
const work = new MemoryFs({ "input.txt": `${NONCE}\n` });
const PROMPT = live
  ? userPrompt ?? "Use Read to read /work/input.txt, then reply with the exact contents of that file."
  : "Read /work/input.txt, then write /work/output.txt containing 'echo ' followed by the token you read.";
const report = { claude: CLAUDE.version, unkernel: unkernelVersion, alpine: ALPINE.image, memory_mib: MEMORY_MIB, user: "user (uid 1000)" };
const PROBE = "free -k | sed -n 2p; for u in http://example.com/ http://192.0.2.1/; do wget -q -T 3 -O /dev/null $u && echo open || echo blocked; done";
let vm, res, probe;
const t0 = Date.now();
try {
  vm = await createKernel({
    memoryMiB: MEMORY_MIB, distro: distroPath, net,
    mounts: { "/opt/cc": { fs: tools, readOnly: true, requestTimeout: 0 }, "/work": { fs: work } },
  });
  report.boot_ms = Date.now() - t0;
  const t1 = Date.now();
  const invocation = vm.exec("/opt/cc/claude", ["-p", PROMPT, "--output-format", "json", "--allowedTools", "Read,Write", "--max-turns", "4", ...(live ? ["--model","sonnet","--tools","Read,Write","--max-budget-usd","0.50","--no-session-persistence"] : [])], {
    user: "user", cwd: "/work", maxBuffer: 1 << 20, signal: AbortSignal.timeout(TIMEOUT_MS),
    env: { HOME: "/home/user", PATH: "/usr/bin:/bin", TERM: "dumb", LANG: "C.UTF-8", SHELL: "/bin/sh",
      ANTHROPIC_BASE_URL: `http://${HOST}`, ANTHROPIC_API_KEY: KEY,
      ...(live ? {CLAUDE_CODE_MAX_OUTPUT_TOKENS:"2048", MAX_THINKING_TOKENS:"0"} : {}),
      DISABLE_AUTOUPDATER: "1", CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: "1", DISABLE_TELEMETRY: "1", DISABLE_ERROR_REPORTING: "1" },
  });
  res = relay ? await Promise.race([
    invocation,
    relay.authFailure.then(status => { throw new Error(`Anthropic refused API access (HTTP ${status})`); }),
  ]) : await invocation;
  report.exec_ms = Date.now() - t1;
  // Second exec in the same guest: memory after the run, and two off-route attempts that must fail.
  if (!live) probe = await vm.exec("sh", ["-c", PROBE], { user: "user", env: { PATH: "/usr/bin:/bin" }, signal: AbortSignal.timeout(30_000) });
} catch (e) {
  report.error = `${e.code ?? e.name}: ${e.message}`;
} finally {
  await vm?.stop();
}

// ---- checks ----
let out = {}; try { out = JSON.parse(res?.stdout ?? ""); } catch {}
if (live) {
  const ok = res?.exitCode === 0 && out.is_error === false && relay.statuses.includes(200)
    && (userPrompt !== undefined || (typeof out.result === "string" && out.result.includes(NONCE)));
  console.log(JSON.stringify({
    pass:ok, claude:CLAUDE.version, model:"sonnet", mode:"live", result:out.result,
    guest_exit:res?.exitCode, upstream_status:relay.statuses, turns:out.num_turns,
    cost_usd:out.total_cost_usd, workspace:work.list("/").sort(),
    ...(report.error ? {error:report.error} : {}),
  }, null, 2));
  process.exit(ok ? 0 : 1);
}
const fileText = (p) => { try { return work.readText(p); } catch { return null; } };
const readReq = requests.find((r) => r.read_result), writeReq = requests.find((r) => r.write_result);
const checks = {
  exit_zero: res?.exitCode === 0,
  result_done: out.result === DONE && out.is_error === false,
  read_saw_file: readReq?.read_result.has_nonce === true && readReq.read_result.is_error === false,
  write_ok: writeReq?.write_result.is_error === false,
  output_file: fileText("/output.txt") === EXPECTED,
  input_unchanged: fileText("/input.txt") === `${NONCE}\n`,
  only_fake_key: requests.length > 0 && requests.every((r) => r.auth_fake),
  off_route_blocked: /^blocked\nblocked\n$/m.test(probe?.stdout ?? "") && refused.includes("dns:example.com") && refused.includes("tcp:192.0.2.1:80"),
};
const mem = /Mem:\s+(\d+)\s+(\d+)\s+\d+\s+\d+\s+(\d+)/.exec(probe?.stdout ?? "");
if (mem) report.guest_mem_after_mib = { total: Math.round(mem[1] / 1024), used: Math.round(mem[2] / 1024), buff_cache: Math.round(mem[3] / 1024) };
Object.assign(report, {
  pass: Object.values(checks).every(Boolean), checks,
  exit_code: res?.exitCode, signal: res?.signal, num_turns: out.num_turns, requests: requests.map(({ method, path, stream, tools, step, ua }) => ({ method, path, stream, tools, step, ua })),
  write_result: writeReq?.write_result.text, refused, workspace: work.list("/").sort(),
  host_max_rss_mb: Math.round(process.resourceUsage().maxRSS / 1024),
});
if (!report.pass) report.guest_output = `${res?.stdout ?? ""}${res?.stderr ?? ""}\n--- probe\n${probe?.stdout ?? ""}${probe?.stderr ?? ""}`.slice(-2000);
console.log(JSON.stringify(report, null, 1));
process.exit(report.pass ? 0 : 1);
