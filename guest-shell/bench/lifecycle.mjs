// Run from guest-shell with: node bench/lifecycle.mjs
// Each sample uses a fresh process. Only the constant workload below enters the guest.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { createKernel, encodeSnapshot } from "unkernel";
import { LimitedFs } from "../src/limited-fs.mjs";

const root = fileURLToPath(new URL("../", import.meta.url));
const command = "sort names > sorted && cat sorted";
const input = "b\na\n";
const expected = "a\nb\n";
const options = { memoryMiB: 64, log: () => {} };
const execOptions = { cwd: "/work", maxBuffer: 4096 };

async function readyGuest() {
  const fs = new LimitedFs();
  const vm = await createKernel({ ...options, mounts: { "/work": fs } });
  // createKernel alone does not wait for userspace and the mount.
  const result = await vm.exec("sh", ["-c", "true"], execOptions);
  assert.equal(result.exitCode, 0);
  return { vm, fs };
}

async function measure(mode) {
  let kernel, restore, vm;
  let fs = new LimitedFs();
  const setup = performance.now();
  if (mode === "ready") {
    ({ vm, fs } = await readyGuest());
  } else if (mode === "module" || mode === "restore") {
    const seed = await readyGuest();
    kernel = seed.vm.module;
    assert.ok(kernel instanceof WebAssembly.Module);
    if (mode === "restore") restore = await seed.vm.snapshot({ stop: true });
    else await seed.vm.stop();
  }
  const rssMiB = process.memoryUsage.rss() / 2 ** 20;
  const start = performance.now();
  fs.writeFile("/names", input);
  const changes = [];
  fs.onChange(change => changes.push(change.path));
  vm ??= await createKernel({ ...options, kernel, restore, mounts: { "/work": fs } });
  const result = await vm.exec("sh", ["-c", command], execOptions);
  await vm.stop();
  assert.equal(result.exitCode, 0, result.stderr);
  assert.equal(result.stdout, expected);
  assert.equal(fs.readText("/sorted"), expected);
  assert.equal(fs.readText("/names"), input);
  assert.ok(changes.includes("/sorted"));
  const elapsed = performance.now() - start;
  const sample = { setupMs: start - setup, commandMs: elapsed, rssBeforeMiB: rssMiB };
  if (restore) sample.snapshotBytes = encodeSnapshot(restore).byteLength;
  return sample;
}

function run(args, stdin) {
  const result = spawnSync(process.execPath, [
    "--experimental-wasm-jspi", "--disable-warning=ExperimentalWarning",
    "--permission", "--allow-fs-read=" + root, "--max-old-space-size=128",
    "--max-semi-space-size=16", ...args,
  ], { cwd: root, env: {}, input: stdin, encoding: "utf8", timeout: 30000, killSignal: "SIGKILL" });
  if (result.error) throw result.error;
  assert.equal(result.status, 0, result.stderr);
  return JSON.parse(result.stdout);
}

function benchmark() {
  const modes = ["runner", "cold", "module", "restore", "ready"];
  const samples = Object.fromEntries(modes.map(mode => [mode, []]));
  const request = JSON.stringify({ command, files: { names: input } });
  for (let round = 0; round < 10; round++) {
    for (const mode of modes) {
      if (mode === "runner") {
        const start = performance.now();
        const result = run(["src/main.mjs"], request);
        const commandMs = performance.now() - start;
        assert.deepEqual(result, { text: expected, exit_code: 0, files: { names: input, sorted: expected } });
        samples.runner.push({ commandMs });
      } else {
        samples[mode].push(run(["bench/lifecycle.mjs", mode]));
      }
    }
    modes.push(modes.shift());
  }
  const sdk = JSON.parse(readFileSync(new URL(import.meta.resolve("unkernel/package.json")), "utf8"));
  console.log(JSON.stringify({ node: process.version, unkernel: sdk.version, samples }, null, 2));
}

if (process.argv[2]) {
  console.log(JSON.stringify(await measure(process.argv[2])));
} else {
  benchmark();
}
