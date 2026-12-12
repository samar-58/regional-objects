// Synthetic files only. See qualification/unkernel/README.md for launch flags.
import assert from "node:assert/strict";
import { createKernel, MemoryFs } from "unkernel";

const options = { memoryMiB: 64, log: () => {} };

async function shell(vm, command) {
  const result = await vm.exec("sh", ["-c", command], { cwd: "/work", maxBuffer: 4096 });
  assert.equal(result.exitCode, 0, result.stderr);
  return result.stdout;
}

async function lazyRead() {
  const fs = new MemoryFs();
  const accessed = new Set();
  for (let i = 0; i < 4096; i++) {
    fs.writeFile("/src/data" + i, () => {
      accessed.add(i);
      return "item:" + i + "\n";
    });
  }
  const changes = [];
  fs.onChange(change => changes.push(change));
  const vm = await createKernel({ ...options, mounts: { "/work": fs } });
  const output = await shell(vm, "cat src/data159 > tmp && mv tmp output && cat output");
  assert.equal(output, "item:159\n");
  assert.equal(fs.readText("/output"), output);
  const stats = vm.mounts.get("/work").stats;
  await vm.stop();
  return { accessed: [...accessed], changes, stats };
}

async function visibility() {
  const fs = new MemoryFs();
  fs.writeFile("/existing", "old");
  const vm = await createKernel({ ...options, mounts: { "/work": fs } });
  const read = () => shell(vm, "cat existing; echo; cat absent 2>/dev/null || echo missing");
  const before = await read();
  fs.writeFile("/existing", "replacement");
  fs.writeFile("/absent", "added");
  const immediate = await read();
  await vm.mounts.get("/work").unmount();
  await vm.mount("/work", fs);
  const remounted = await read();
  await vm.stop();
  assert.equal(remounted, "replacement\nadded");
  return { before, immediate, remounted };
}

async function repeatRestore(worker) {
  const seed = await createKernel({ ...options, mounts: { "/work": new MemoryFs() } });
  await shell(seed, "true");
  const kernel = seed.module;
  const restore = await seed.snapshot({ stop: true });
  const samples = [];
  for (let i = 0; i < 40; i++) {
    const start = performance.now();
    const fs = new MemoryFs();
    fs.writeFile("/input", String(i));
    const vm = await createKernel({ ...options, kernel, restore, worker, mounts: { "/work": fs } });
    const output = await shell(vm, "test ! -e /tmp/scratch && test ! -e out && cat input > out && touch /tmp/scratch && cat out");
    assert.equal(output, String(i));
    assert.equal(fs.readText("/out"), String(i));
    await vm.stop();
    const rssMiB = process.memoryUsage.rss() / 2 ** 20;
    samples.push({ ms: performance.now() - start, rssMiB });
    if (rssMiB > 850) break;
  }
  return { worker, samples };
}

switch (process.argv[2]) {
  case "files":
    console.log(JSON.stringify({ lazy: await lazyRead(), visibility: await visibility() }));
    break;
  case "inline":
  case "worker":
    console.log(JSON.stringify(await repeatRestore(process.argv[2] === "worker")));
    break;
  default:
    throw new Error("Choose files, inline or worker");
}
