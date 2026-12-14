// The supervisor verifies the complete image. The bundled profile selects
// a single executable or a padded JSON index followed by the regular files.
export function runtimeMount(fs, size, read, { profile, index_bytes, entrypoints }) {
  const files = new Map();
  let start = 0;
  let entries;
  if (index_bytes > 0) {
    if (index_bytes >= size) throw new Error("invalid runtime index size");
    const index = new Uint8Array(index_bytes);
    read(0, index);
    entries = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(index));
    start = index.length;
  } else if (index_bytes === 0 && /^[a-z][a-z0-9-]*$/.test(profile)) {
    entries = [["bin/" + profile, size]];
  } else {
    throw new Error("invalid runtime");
  }
  if (!Array.isArray(entries)) throw new Error("invalid runtime index");
  for (const entry of entries) {
    if (!Array.isArray(entry) || entry.length !== 2) throw new Error("invalid runtime entry");
    const [name, length] = entry;
    if (typeof name !== "string" || name.includes("\0")) throw new Error("invalid runtime name");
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
  for (const name of entrypoints) {
    if (!files.get("/" + name)?.length) throw new Error("missing runtime entrypoint");
  }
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
