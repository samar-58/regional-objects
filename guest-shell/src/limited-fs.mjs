// The in-memory /work file system, bounded while the guest runs so a command cannot grow
// host memory without limit. Final-state limits (64 files, 4096 bytes each) are checked
// after the command; these in-run caps are looser so temporary files still work.
import { MemoryFs, FsError } from "./sdk.mjs";

export const RUN_LIMITS = Object.freeze({
  /** Largest any single /work file may grow during the command. */
  maxFileBytes: 64 * 1024,
  /** Most files, directories and links that may exist under /work at once. */
  maxEntries: 256,
});

export class LimitedFs extends MemoryFs {
  #count() {
    let n = 0;
    const walk = (dir) => {
      for (const e of super.readdir(dir)) {
        n++;
        if (e.type === "dir") walk(dir === "/" ? `/${e.name}` : `${dir}/${e.name}`);
      }
    };
    walk("/");
    return n;
  }

  #roomForOne() {
    if (this.#count() >= RUN_LIMITS.maxEntries) throw new FsError("ENOSPC", "guest-shell: too many entries under /work");
  }

  #checkSize(size) {
    if (size > RUN_LIMITS.maxFileBytes) throw new FsError("EFBIG", "guest-shell: file too large");
  }

  #wrap(path, file) {
    const fs = this;
    return {
      read: (off, len) => file.read(off, len),
      write: file.write
        ? async (off, data) => {
            const cur = (await file.getattr?.())?.size ?? fs.stat(path)?.size ?? 0;
            fs.#checkSize(Math.max(cur, off + data.length));
            return file.write(off, data);
          }
        : undefined,
      getattr: file.getattr ? () => file.getattr() : undefined,
      setattr: file.setattr
        ? (attr) => {
            if (attr.size !== undefined) fs.#checkSize(attr.size);
            return file.setattr(attr);
          }
        : undefined,
      fsync: file.fsync ? () => file.fsync() : undefined,
      close: file.close ? () => file.close() : undefined,
    };
  }

  open(path, flags) {
    return this.#wrap(path, super.open(path, flags));
  }

  create(path, mode) {
    if (!this.exists(path)) this.#roomForOne();
    return this.#wrap(path, super.create(path, mode));
  }

  mkdir(path, mode) {
    this.#roomForOne();
    return super.mkdir(path, mode);
  }

  symlink(path, target) {
    this.#roomForOne();
    return super.symlink(path, target);
  }

  setattr(path, attr) {
    if (attr.size !== undefined) this.#checkSize(attr.size);
    return super.setattr(path, attr);
  }
}
