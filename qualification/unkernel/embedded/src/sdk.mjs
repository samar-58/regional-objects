import { createKernelOn, MemoryFs } from "./core.mjs";
export { MemoryFs, FsError } from "./core.mjs";

const BLOCK = 128 * 1024;

// Each mount keeps at most 16 recently used blocks (2 MiB) in this child.
// Copy into SDK buffers so writes to a returned view cannot affect a later read.
function blockReader(node, size, timings) {
  const cache = new Map();
  return (offset, dest) => {
    if (!Number.isSafeInteger(offset) || offset < 0 || offset + dest.length > size) {
      throw new RangeError("invalid image read");
    }
    for (let done = 0; done < dest.length;) {
      const index = Math.floor(offset / BLOCK);
      let bytes = cache.get(index);
      if (!bytes) {
        const length = Math.min(BLOCK, size - index * BLOCK);
        if (cache.size === 16) {
          const oldest = cache.keys().next().value;
          bytes = new Uint8Array(cache.get(oldest).buffer, 0, length);
          cache.delete(oldest);
        } else {
          bytes = new Uint8Array(new ArrayBuffer(BLOCK), 0, length);
        }
        const before = performance.now();
        if (!Deno.core.ops.op_image_block(node, index, bytes)) throw new Error("image block unavailable");
        timings.imageRpcUs += (performance.now() - before) * 1000;
        timings.imageBytes += bytes.length;
      } else {
        cache.delete(index);
      }
      cache.set(index, bytes);
      const start = offset % BLOCK;
      const count = Math.min(dest.length - done, bytes.length - start);
      dest.set(bytes.subarray(start, start + count), done);
      done += count;
      offset += count;
    }
  };
}

// MemoryFs supplies the inode, directory and mode semantics. Only the data
// and length of the single executable come from the verified block reader.
function nodeMount(size, read) {
  const fs = new MemoryFs();
  fs.writeFile("/bin/node", new Uint8Array(), { mode: 0o755 });
  const getattr = path => {
    const attr = fs.getattr(path);
    if (attr.type === "file") attr.size = size;
    return attr;
  };
  return {
    getattr,
    readdir: path => fs.readdir(path),
    readlink: path => fs.readlink(path),
    open(path, flags) {
      fs.open(path, flags);
      return {
        getattr: () => getattr(path),
        read(offset, length) {
          if (offset >= size) return new Uint8Array();
          const data = new Uint8Array(Math.min(length, size - offset));
          read(offset, data);
          return data;
        },
      };
    },
  };
}

export function nodeToolchain() {
  const ops = Deno.core.ops;
  const profile = ops.op_node_profile();
  if (!profile) return null;
  const [memoryMiB, startupMs, sizes] = profile;
  const timings = { startupMs, imageBytes: 0, imageRpcUs: 0 };
  let tools, diskSize, read;
  if (sizes) {
    tools = nodeMount(sizes[0], blockReader(true, sizes[0], timings));
    diskSize = sizes[1];
    read = blockReader(false, diskSize, timings);
  } else {
    const node = ops.op_node_image(true);
    const bytes = ops.op_node_image(false);
    timings.imageBytes = node.length + bytes.length;
    tools = new MemoryFs();
    tools.writeFile("/bin/node", () => node, { mode: 0o755 });
    diskSize = bytes.length;
    read = (offset, view) => view.set(bytes.subarray(offset, offset + view.length));
  }
  const distro = {
    size: diskSize,
    readOnly: true,
    read(offset, views) {
      for (const view of views) {
        if (offset < 0 || offset + view.length > diskSize) throw new RangeError("distro read");
        read(offset, view);
        offset += view.length;
      }
    },
  };
  return { memoryMiB, distro, tools, timings };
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
