import assert from "node:assert/strict";
import { test } from "node:test";
import { MemoryFs } from "unkernel";
import { runtimeMount } from "../../qualification/unkernel/embedded/src/runtime-mount.mjs";

function mount(entries, payload, profile = "python", entrypoints = []) {
  const header = entries ? JSON.stringify(entries).padEnd(64 * 1024, " ") : "";
  const image = Buffer.from(header + payload);
  const read = (offset, dest) => dest.set(image.subarray(offset, offset + dest.length));
  return runtimeMount(new MemoryFs(), image.length, read, { profile, entrypoints, index_bytes: header.length });
}

test("verified runtime files have independent sizes and bounded reads", () => {
  const fs = mount([["bin/python3", 3], ["lib/empty", 0], ["lib/last", 4]], "elfdata");
  const first = fs.open("/bin/python3", {});
  const last = fs.open("/lib/last", {});
  assert.equal(first.getattr().size, 3);
  assert.equal(fs.getattr("/lib/last").size, 4);
  assert.equal(Buffer.from(first.read(1, 50)).toString(), "lf");
  assert.equal(Buffer.from(last.read(0, 4)).toString(), "data");
  assert.equal(first.read(3, 1).length, 0);
  assert.equal(fs.open("/lib/empty", {}).read(0, 4).length, 0);
  assert.throws(() => last.read(-1, 2), RangeError);
  assert.throws(() => last.read(0, -1), RangeError);
});

test("invalid runtime indexes fail before mounting", () => {
  for (const entries of [
    [["bin/a", 4]], [["bin/a", 2]], [["bin/a", -1]], [["bin/a", 1], ["bin/a", 2]],
    [["../a", 3]], [["/a", 3]], [["bin//a", 3]], [["./a", 3]],
  ]) assert.throws(() => mount(entries, "abc"), /invalid runtime/);
});

test("single executables start at byte zero and only expose the selected runtime", () => {
  for (const name of ["node", "bun"]) {
    const fs = mount(null, "data", name);
    assert.equal(Buffer.from(fs.open("/bin/" + name, {}).read(0, 8)).toString(), "data");
    assert.throws(() => fs.getattr("/bin/" + (name === "node" ? "bun" : "node")));
  }
  assert.throws(() => mount(null, "data", "../other"), /invalid runtime/);
});

test("indexed browser profiles require the pinned entrypoints", () => {
  const files = [["bin/preview", 2], ["preview.mjs", 2]];
  const required = ["bin/preview", "preview.mjs"];
  const fs = mount(files, "abcd", "chromium", required);
  assert.equal(Buffer.from(fs.open("/preview.mjs", {}).read(0, 2)).toString(), "cd");
  assert.throws(() => mount(files, "abcd", "chromium", ["bin/chromium"]), /missing runtime/);
  assert.throws(() => mount([["bin/preview", 0], ["preview.mjs", 2]], "ab", "chromium", required), /missing runtime/);
});
