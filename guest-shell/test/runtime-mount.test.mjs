import assert from "node:assert/strict";
import { test } from "node:test";
import { MemoryFs } from "unkernel";
import { runtimeMount } from "../../qualification/unkernel/embedded/src/runtime-mount.mjs";

function mount(entries, payload) {
  const header = entries ? JSON.stringify(entries).padEnd(64 * 1024, " ") : "";
  const image = Buffer.from(header + payload);
  const read = (offset, dest) => dest.set(image.subarray(offset, offset + dest.length));
  return runtimeMount(new MemoryFs(), image.length, read, !!entries);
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

test("the Node executable still starts at byte zero without an index", () => {
  const fs = mount(null, "node");
  assert.equal(Buffer.from(fs.open("/bin/node", {}).read(0, 8)).toString(), "node");
});
