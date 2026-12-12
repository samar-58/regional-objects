import { createKernelOn } from "./core.mjs";
export { MemoryFs, FsError } from "./core.mjs";

export async function createKernel(options) {
  const kernel = Deno.core.ops.op_kernel();
  if (!(kernel instanceof WebAssembly.Module)) throw new Error("failed to compile bundled kernel");
  return createKernelOn({}, { ...options, kernel });
}
