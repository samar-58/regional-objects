import { createKernelOn, MemoryFs } from "./core.mjs";
export { MemoryFs, FsError } from "./core.mjs";

// Only the trusted supervisor can select this image. Both buffers have
// already been checked and their files closed before the sandbox starts.
export function nodeToolchain() {
  const ops = Deno.core.ops;
  const profile = ops.op_node_profile();
  if (!profile) return null;
  const [memoryMiB, startupMs] = profile;
  const node = ops.op_node_image(true);
  const bytes = ops.op_node_image(false);
  const tools = new MemoryFs();
  // A dynamic file avoids a second full copy of the executable.
  tools.writeFile("/bin/node", () => node, { mode: 0o755 });
  const distro = {
    size: bytes.length,
    readOnly: true,
    read(offset, views) {
      for (const view of views) {
        if (offset < 0 || offset + view.length > bytes.length) throw new RangeError("distro read");
        view.set(bytes.subarray(offset, offset + view.length));
        offset += view.length;
      }
    },
  };
  return { memoryMiB, distro, tools, timings: { startupMs } };
}

export async function createKernel(options, timings) {
  const start = performance.now();
  const kernel = Deno.core.ops.op_kernel();
  if (!(kernel instanceof WebAssembly.Module)) throw new Error("failed to compile bundled kernel");
  const compiled = performance.now();
  const vm = await createKernelOn({}, { ...options, kernel });
  if (timings) {
    timings.compileMs = Math.round(compiled - start);
    timings.bootMs = Math.round(performance.now() - compiled);
  }
  return vm;
}
