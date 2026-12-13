// Copied beside the verified SDK by node_lifecycle.py. Only synthetic inputs
// enter this process. No process or writable mount handles a second request.
import assert from "node:assert/strict";
import { readFileSync, readdirSync } from "node:fs";
import { join, relative } from "node:path";
import { createKernel, decodeSnapshot, encodeSnapshot, MemoryFs, nodeFs } from "./sdk/dist/node.mjs";

const [mode, memory, idleMs] = process.argv.slice(2);
const root = process.cwd();
const work = new MemoryFs();
const options = {
  memoryMiB: Number(memory), distro: join(root, "debian.erofs"), log: () => {},
  mounts: { "/work": work, "/opt/tool": { fs: nodeFs(join(root, "tools")), readOnly: true } },
};
const exec = {
  cwd: "/work", user: "user", env: { PATH: "/opt/tool/bin:/usr/bin:/bin" }, maxBuffer: 65536,
};
const send = data => console.log(JSON.stringify(data));
let vm;

if (mode === "module") {
  options.kernel = await WebAssembly.compile(readFileSync("sdk/dist/unkernel.wasm"));
}
if (mode === "template" || mode === "ready") {
  vm = await createKernel(options);
  const result = await vm.exec("sh", ["-c", "true"], { ...exec, signal: AbortSignal.timeout(20000) });
  assert.equal(result.exitCode, 0);
}
if (mode === "template") {
  assert.deepEqual(work.list(), []);
  const snapshot = await vm.snapshot({ stop: true });
  process.stdout.write(encodeSnapshot(snapshot));
} else {
  try {
    await run();
  } finally {
    await vm?.stop();
  }
}

async function run() {
  let expiry;
  if (mode === "ready" || mode === "module") {
    // A one-slot pool. The parent limits idle RSS and kills a stalled process.
    expiry = setTimeout(() => process.exit(75), Number(idleMs));
    send({ idleRssMiB: process.memoryUsage.rss() / 2 ** 20 });
  }
  let request = "";
  for await (const chunk of process.stdin) request += chunk;
  clearTimeout(expiry);
  const { files, marker, action } = JSON.parse(request);
  assert.deepEqual(work.list(), []);
  for (const [name, bytes] of Object.entries(files)) work.writeFile("/" + name, bytes);
  work.writeFile("/input", marker);
  const sdk = join(root, "sdk");
  for (const entry of readdirSync(sdk, { recursive: true, withFileTypes: true })) {
    if (entry.isDirectory()) continue;
    assert.ok(entry.isFile());
    const path = join(entry.parentPath, entry.name);
    const name = relative(sdk, path);
    if (name !== "dist/unkernel.wasm") work.writeFile("/node_modules/unkernel/" + name, readFileSync(path));
  }

  let decodeMs = 0;
  if (mode === "restore") {
    const start = performance.now();
    options.restore = decodeSnapshot(readFileSync("template"));
    decodeMs = performance.now() - start;
  }
  vm ??= await createKernel(options);
  const cancel = new AbortController();
  work.onChange(event => {
    if (event.path !== "/output" || event.type !== "write") return;
    assert.equal(work.readText("/output"), marker);
    send({ written: marker });
    if (action === "cancel") setImmediate(() => cancel.abort());
  });
  const script = `set -e
test ! -e /sys/class/net/eth0
test ! -e /tmp/previous
test ! -e /work/output
test ! -e /proc/self/fd/9
test -z "$PREVIOUS"
test -s node_modules/unkernel/package.json
cat /proc/sys/kernel/random/boot_id /proc/sys/kernel/random/uuid
export PREVIOUS=used
exec 9>/tmp/previous
cat input > output
${action === "test" ? "node --test --test-reporter=tap test/protocol.test.mjs" : "sleep 10"}`;
  const signal = AbortSignal.any([cancel.signal, AbortSignal.timeout(20000)]);
  const command = vm.exec("sh", ["-c", script], { ...exec, signal });
  if (action === "cancel") {
    await assert.rejects(command, error => error.code === "ABORTED" || error.name === "AbortError");
    assert.equal(work.readText("/output"), marker);
    send({ cancelled: true });
    return;
  }
  const result = await command;
  assert.equal(result.exitCode, 0, result.stderr + result.stdout);
  const [boot, uuid, ...tap] = result.stdout.split("\n");
  for (const value of [boot, uuid]) assert.match(value, /^[0-9a-f-]{36}$/);
  for (const line of ["# tests 6", "# pass 6", "# fail 0"]) assert.ok(tap.includes(line));
  assert.equal(work.readText("/output"), marker);
  for (const [name, bytes] of Object.entries(files)) assert.equal(work.readText("/" + name), bytes);
  send({ boot, uuid, decodeMs, passed: 6, peakRssMiB: process.resourceUsage().maxRSS / 1024 });
}
