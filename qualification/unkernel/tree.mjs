// One isolated process for one fixed test/edit cycle. The host materializes
// verified project bytes. This runner has no access to the object or blob store.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const [root, distro] = process.argv.slice(2);
const { files, command } = JSON.parse(readFileSync(0, "utf8"));
const { createKernel, MemoryFs, nodeFs } = await import(
  pathToFileURL(join(root, "candidate/dist/node.mjs"))
);
const work = new MemoryFs();
for (const [name, bytes] of Object.entries(files)) {
  work.writeFile("/" + name, Buffer.from(bytes, "base64"));
}
work.writeLink("/node_modules", "/deps");
const vm = await createKernel({
  memoryMiB: 64, distro, jit: false, log: () => {},
  mounts: {
    "/work": work,
    "/opt/tool": { fs: nodeFs(join(root, "tools")), readOnly: true },
    "/deps": { fs: nodeFs(join(root, "dependencies")), readOnly: true },
  },
});
try {
  const run = script => vm.exec("sh", ["-c", script], {
    cwd: "/work", user: "user", env: { PATH: "/opt/tool/bin:/usr/bin:/bin" },
    maxBuffer: 64 * 1024, signal: AbortSignal.timeout(25_000),
  });
  const check = await run(`test ! -e /sys/class/net/eth0 && ! touch /deps/unexpected &&
    node -e 'if (typeof require("unkernel").createKernel !== "function") process.exit(1)'`);
  assert.equal(check.exitCode, 0, check.stderr);
  const result = await run(command);
  const tap = String(result.stdout);
  assert.match(tap, /^# tests 6$/m);
  const passed = Number(tap.match(/^# pass (\d+)$/m)[1]);
  if (passed === 5) assert.match(tap, /^not ok 4 - file limits and traversal fail closed$/m);
  const changes = {};
  for (const [name, before] of Object.entries(files)) {
    const after = Buffer.from(work.readFile("/" + name)).toString("base64");
    if (after !== before) changes[name] = after;
  }
  console.log(JSON.stringify({
    passed, exitCode: result.exitCode, changes,
    dependencyBytesRead: vm.mounts.get("/deps").stats.bytesRead,
  }));
} finally {
  await vm.stop();
}
