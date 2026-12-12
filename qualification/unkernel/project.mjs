// Run via project.py. Only verified tools and the four fixture files enter the guest.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync, readdirSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { pathToFileURL } from "node:url";

const [root, distro, sdk, memory, mode, setup, ...flags] = process.argv.slice(2);
const { createKernel, MemoryFs, encodeSnapshot, nodeFs } = await import(
  pathToFileURL(join(root, sdk, "dist/node.mjs"))
);
const options = { memoryMiB: Number(memory), distro, jit: !flags.includes("--no-jit"), log: () => {} };
const files = ["package.json", "package-lock.json", "src/protocol.mjs", "test/protocol.test.mjs"];
const project = new URL("../../guest-shell/", import.meta.url);
const source = Object.fromEntries(files.map(file => [file, readFileSync(new URL(file, project), "utf8")]));
const locked = JSON.parse(source["package-lock.json"]).packages["node_modules/unkernel"];
const original = source["src/protocol.mjs"];
const broken = original.replace("maxFiles: 64,", "maxFiles: 63,");
assert.notEqual(broken, original);
const hash = bytes => createHash("sha256").update(bytes).digest("hex");
const report = {
  memoryMiB: options.memoryMiB, tools: mode, setup, jit: options.jit,
  single: flags.includes("--single"), sourceSha256: hash(original), stages: {},
};

function addTree(fs, directory, prefix) {
  for (const entry of readdirSync(directory, { recursive: true, withFileTypes: true })) {
    if (entry.isDirectory()) continue;
    assert.ok(entry.isFile(), entry.name);
    const path = join(entry.parentPath, entry.name);
    fs.writeFile(prefix + "/" + relative(directory, path), readFileSync(path));
  }
}

async function measure(name, action) {
  const before = process.cpuUsage();
  const start = performance.now();
  const value = await action();
  const cpu = process.cpuUsage(before);
  report.stages[name] = {
    wallMs: Math.round(performance.now() - start),
    cpuMs: Math.round((cpu.user + cpu.system) / 1000),
    rssMiB: Math.round(process.memoryUsage.rss() / 2 ** 20),
  };
  return value;
}

const deps = new MemoryFs();
const tools = await measure("prepareMounts", () => {
  addTree(deps, join(root, "pin"), "/unkernel");
  const dir = join(root, "tools");
  if (mode === "lazy") return nodeFs(dir);
  const fs = new MemoryFs();
  fs.writeFile("/bin/node", readFileSync(join(dir, "bin/node")), { mode: 0o755 });
  addTree(fs, join(dir, "lib/node_modules/npm"), "/lib/node_modules/npm");
  return fs;
});

function mounts(work) {
  return {
    "/opt/tool": { fs: tools, readOnly: true },
    "/deps": { fs: deps, readOnly: true },
    "/work": work,
  };
}

async function command(vm, script, expected = 0) {
  const result = await vm.exec("sh", ["-c", script], {
    cwd: "/work", user: "user", env: { PATH: "/opt/tool/bin:/usr/bin:/bin" },
    maxBuffer: 64 * 1024, signal: AbortSignal.timeout(60_000),
  });
  assert.equal(result.exitCode, expected, script + "\n" + result.stdout + result.stderr);
  return result.stdout.trim();
}

function workspace(preinstalled) {
  const work = new MemoryFs();
  for (const file of files) work.writeFile("/" + file, source[file]);
  if (preinstalled) work.writeLink("/node_modules", "/deps");
  return work;
}

async function tests(vm, name, failing = false) {
  const tap = await measure(name, () =>
    command(vm, "node --test --test-reporter=tap test/protocol.test.mjs", failing ? 1 : 0));
  assert.match(tap, /^# tests 6$/m);
  assert.match(tap, failing ? /^# pass 5$/m : /^# pass 6$/m);
  if (failing) assert.match(tap, /^not ok 4 - file limits and traversal fail closed$/m);
  report.stages[name].passed = failing ? 5 : 6;
}

async function checkDependency(vm, name) {
  const version = await measure(name, () => command(vm,
    `node -e 'require("node:assert")(typeof require("unkernel").createKernel === "function"); console.log(require("unkernel/package.json").version)'`));
  assert.equal(version, locked.version);
}

async function edit(vm, work, from, to, expected) {
  await command(vm, `sed -i 's/maxFiles: ${from},/maxFiles: ${to},/' src/protocol.mjs`);
  const text = work.readText("/src/protocol.mjs");
  assert.equal(text, expected);
  source["src/protocol.mjs"] = text;
}

const clean = "test ! -e /tmp/previous && test ! -e /work/previous && test ! -e /sys/class/net/eth0";
const mark = "touch /tmp/previous /work/previous";
const work = workspace(setup === "prepared");
const initialMounts = mounts(work);
if (setup === "install") {
  const cache = new MemoryFs();
  const digest = Buffer.from(locked.integrity.slice("sha512-".length), "base64").toString("hex");
  const archive = readFileSync(join(dirname(distro), "unkernel.tgz"));
  cache.writeFile(`/_cacache/content-v2/sha512/${digest.slice(0, 2)}/${digest.slice(2, 4)}/${digest.slice(4)}`, archive);
  initialMounts["/cache"] = cache;
}
const start = performance.now();
const cold = await measure("coldBoot", async () => {
  const vm = await createKernel({ ...options, mounts: initialMounts });
  await command(vm, clean);
  return vm;
});
try {
  report.guestNode = await command(cold, "node --version");
  if (setup === "install") {
    await measure("install", () => command(cold,
      "node /opt/tool/lib/node_modules/npm/bin/npm-cli.js ci --offline --cache=/cache --no-audit --no-fund --ignore-scripts"));
  }
  await checkDependency(cold, "installedLookup");
  await tests(cold, "before");
  await edit(cold, work, 64, 63, broken);
  await command(cold, mark);
  report.installedWork = cold.mounts.get("/work").stats;
  report.installedTools = cold.mounts.get("/opt/tool").stats;
  const jit = cold.stats().jit;
  assert.equal(jit.enabled, options.jit);
  report.compiledBlocks = jit.compiled;
} finally {
  await cold.stop();
}
report.firstGuestMs = Math.round(performance.now() - start);
report.firstPeakRssMiB = Math.round(process.resourceUsage().maxRSS / 1024);

if (!report.single) {
  await restoreAndRepair();
  report.peakRssMiB = Math.round(process.resourceUsage().maxRSS / 1024);
}
console.log(JSON.stringify(report));

// Abort only after observing a write, then discard this guest's entire overlay.
async function interrupt(vm, fs) {
  const controller = new AbortController();
  const changed = fs.onChange(event => {
    if (event.type === "write" && event.path === "/src/protocol.mjs") {
      setImmediate(() => controller.abort());
    }
  });
  try {
    await assert.rejects(vm.exec("sh", ["-c", "echo interrupted > src/protocol.mjs && sleep 10"], {
      cwd: "/work", user: "user", signal: controller.signal,
    }), error => error.code === "ABORTED" || error.name === "AbortError");
    assert.equal(fs.readText("/src/protocol.mjs"), "interrupted\n");
  } finally {
    changed();
  }
}

// Capture a tenant-free machine. Each restored command receives an independent work tree.
async function restoreAndRepair() {
  const seed = await measure("cleanBoot", async () => {
    const vm = await createKernel({ ...options, mounts: mounts(new MemoryFs()) });
    await command(vm, clean);
    return vm;
  });
  const restore = await measure("capture", () => seed.snapshot({ stop: true }));
  report.snapshotBytes = encodeSnapshot(restore).byteLength;

  for (const changed of [true, false]) {
    const next = workspace(true);
    const label = changed ? "broken" : "fixed";
    const vm = await measure(label + "Restore", async () => {
      const guest = await createKernel({ ...options, kernel: seed.module, restore, mounts: mounts(next) });
      await command(guest, clean);
      return guest;
    });
    try {
      await command(vm, "! touch /deps/unexpected && ! touch /opt/tool/unexpected");
      await checkDependency(vm, label + "Lookup");
      await tests(vm, label, changed);
      if (changed) await edit(vm, next, 63, 64, original);
      await command(vm, mark);
      if (changed) await measure("interrupt", () => interrupt(vm, next));
      report[label + "Work"] = vm.mounts.get("/work").stats;
      report[label + "Tools"] = vm.mounts.get("/opt/tool").stats;
    } finally {
      await vm.stop();
    }
  }
  assert.equal(source["src/protocol.mjs"], original);
}
