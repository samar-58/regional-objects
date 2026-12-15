import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { BIN, invoke } from "./helpers.mjs";

const embedded = { skip: !process.env.REGIONAL_TEST_GUEST_BIN };

// Wait for the ready frame before writing anything. In particular, a tree
// child must reach readiness without receiving metadata or even a root inode.
async function preboot(request, serve) {
  const args = serve ? ["--tree", "--preboot"] : ["--preboot", "--wasm-baseline-only"];
  const child = spawn(BIN, args, { env: {}, timeout: 30_000, killSignal: "SIGKILL" });
  const closed = once(child, "close");
  let stderr = "";
  child.stderr.setEncoding("utf8").on("data", data => { stderr += data; });
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  try {
    assert.equal((await lines.next()).value, '{"ready":true}', stderr);
    if (serve) child.stdin.write(JSON.stringify(request) + "\n");
    else child.stdin.end(JSON.stringify(request));
    let result;
    for await (const line of lines) {
      assert.equal(result, undefined, "unexpected frame after result");
      const frame = JSON.parse(line);
      if (frame.op) child.stdin.write(JSON.stringify(serve(frame)) + "\n");
      else result = frame;
    }
    const [code, signal] = await closed;
    assert.equal(signal, null, stderr);
    return { code, result, stderr };
  } finally {
    child.kill("SIGKILL");
  }
}

test("a prebooted shell accepts one private workspace and drops privileges", embedded, async () => {
  const bootIds = new Set();
  for (const marker of ["one", "two"]) {
    const { code, result, stderr } = await preboot({
      command: "test ! -e /tmp/prior && touch /tmp/prior && cp input output && id -u && cat /proc/sys/kernel/random/boot_id",
      files: { input: marker },
    });
    assert.equal(code, 0, stderr);
    assert.equal(result.exit_code, 0, result.text);
    assert.deepEqual(result.files, { input: marker, output: marker });
    assert.match(result.text, /^1000\n[0-9a-f-]{36}\n$/);
    bootIds.add(result.text);
  }
  assert.equal(bootIds.size, 2);
});

test("a prebooted tree mounts only the assigned workspace, then exits with stdin open", embedded, async () => {
  const { code, result, stderr } = await preboot({ command: "pwd; ls", files: {} }, ({ op, path }) => {
    if (op === "list") {
      assert.equal(path, "/");
      return { value: [{ name: "claimed", type: "file", ino: 2 }] };
    }
    assert.equal(op, "stat");
    const dir = path === "/";
    if (!dir && path !== "/claimed") return { error: "ENOENT" };
    return { value: {
      type: dir ? "dir" : "file", ino: dir ? 1 : 2, mode: dir ? 0o755 : 0o644, uid: 1000, gid: 1000,
      nlink: dir ? 2 : 1, version: 0, size: 0, mtimeMs: 0, atimeMs: 0, ctimeMs: 0,
    } };
  });
  assert.equal(code, 0, stderr);
  assert.deepEqual(result, { text: "/work\nclaimed\n", exit_code: 0, files: {} });
});

test("a prebooted shell rejects invalid requests before any workspace access", embedded, async () => {
  const { code, result, stderr } = await preboot(
    { command: "true", files: { "../bad": "no" } }, () => assert.fail("unexpected workspace request"),
  );
  assert.equal(code, 2, stderr);
  assert.equal(result, undefined);
  assert.equal(JSON.parse(stderr.trim().split("\n").at(-1)).error, "path");
});

test("toolchain profiles cannot advertise preboot readiness", embedded, async () => {
  const r = await invoke("", { args: ["--tree", "--node-toolchain=/unused", "--preboot"] });
  assert.equal(r.code, 2, r.stderr);
  assert.equal(r.stdout, "");
  assert.match(r.stderr, /preboot requires BusyBox/);
});
