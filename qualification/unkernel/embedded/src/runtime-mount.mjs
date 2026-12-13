// The Python image starts with a fixed-size JSON index of [path, length]
// pairs, then the file bytes in index order. The worker pins the whole image.
// Node and Bun each have a single executable.
export function runtimeMount(fs, size, read, runtime) {
  const files = new Map();
  let start = 0;
  let entries;
  if (runtime === "python") {
    const index = new Uint8Array(64 * 1024);
    read(0, index);
    entries = JSON.parse(new TextDecoder().decode(index));
    start = index.length;
  } else if (runtime === "node" || runtime === "bun") {
    entries = [["bin/" + runtime, size]];
  } else {
    throw new Error("invalid runtime");
  }
  for (const [name, length] of entries) {
    const path = "/" + name;
    if (name.split("/").some(p => !p || p === "." || p === "..") || files.has(path) ||
        !Number.isSafeInteger(length) || length < 0 || length > size - start) {
      throw new Error("invalid runtime index");
    }
    files.set(path, { start, length });
    fs.writeFile(path, new Uint8Array(), { mode: name.startsWith("bin/") ? 0o755 : 0o644 });
    start += length;
  }
  if (start !== size) throw new Error("invalid runtime size");
  const getattr = path => {
    const attr = fs.getattr(path);
    if (attr.type === "file") attr.size = files.get(path).length;
    return attr;
  };
  return {
    getattr,
    readdir: path => fs.readdir(path),
    readlink: path => fs.readlink(path),
    open(path, flags) {
      const handle = fs.open(path, flags);
      const file = files.get(path);
      if (!file) return handle;
      return {
        getattr: () => getattr(path),
        read(offset, length) {
          if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(length) || length < 0) {
            throw new RangeError("invalid file range");
          }
          if (offset >= file.length) return new Uint8Array();
          const data = new Uint8Array(Math.min(length, file.length - offset));
          read(file.start + offset, data);
          return data;
        },
      };
    },
  };
}
