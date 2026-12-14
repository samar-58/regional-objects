// Synchronous RPC to the supervising worker. No artifact credentials, storage
// addresses or host paths enter the guest. The worker owns all private writes.
import { FsError } from "./sdk.mjs";

// One tree and one command per child. The SDK returns from createKernel
// before Linux first asks for the workspace.
export let firstRequest;
export let workspaceRpcMs = 0;

function rpc(op, fields) {
  const request = JSON.stringify({ op, ...fields });
  const start = performance.now();
  firstRequest ??= start;
  const response = Deno.core.ops.op_workspace(request);
  workspaceRpcMs += performance.now() - start;
  const reply = JSON.parse(response);
  if (reply.error) throw new FsError(reply.error, op);
  return reply.value;
}

function handle(ino) {
  return {
    read(offset, length) {
      return Uint8Array.fromBase64(rpc("read", { ino, offset, length }));
    },
    write(offset, bytes) {
      return rpc("write", { ino, offset, data: bytes.toBase64() });
    },
    getattr: () => rpc("fstat", { ino }),
    setattr: attr => rpc("fsetattr", { ino, attr }),
  };
}

export const tree = {
  getattr: path => rpc("stat", { path }),
  readdir: path => rpc("list", { path }),
  readlink: path => rpc("readlink", { path }),
  open: (path, flags) => handle(rpc("open", { path, truncate: !!flags.truncate })),
  create: (path, mode) => handle(rpc("create", { path, mode })),
  mkdir: (path, mode) => rpc("mkdir", { path, mode }),
  symlink: (path, target) => rpc("link", { path, target }),
  remove: (path, dir) => rpc("remove", { path, dir: !!dir }),
  rename: (from, to) => rpc("rename", { from, to }),
  setattr: (path, attr) => rpc("setattr", { path, attr }),
};
