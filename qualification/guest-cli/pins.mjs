// Every external input of the guest-cli experiment, pinned. prepare.mjs refuses anything else.
import { tmpdir } from "node:os";
import { join } from "node:path";

export const CLAUDE = {
  package: "@anthropic-ai/claude-code-linux-arm64-musl",
  version: "2.1.334",
  url: "https://registry.npmjs.org/@anthropic-ai/claude-code-linux-arm64-musl/-/claude-code-linux-arm64-musl-2.1.334.tgz",
  // npm's dist.integrity for the tarball.
  integrity: "sha512-/nexhNfS4K+UtLJn033H1rr1e8nwnk47XMu7yLpRgGB6/8tWoiKqqf6HWlDYBjVXFPVlo0DyOGbqJjnzMw3rdA==",
  member: "package/claude",
  size: 387742440,
  sha256: "2d3320f20fbfa7ef690862cab0fa4d64ba87ccef7aab12920bb0028eccdb53ab",
};

// The Alpine image from the release matching guest-shell's pinned unkernel 0.3.0-261130-3ef745b.
// fetchDistro() checks it against that release's distros.json; this pin also fixes the content.
export const ALPINE = {
  unkernel: "0.3.0-261130-3ef745b",
  image: "alpine-3.24.4-1126495fedd7c694",
  size: 4046848,
  sha256: "b7f5c84d35dbcb999a8b59e57928fc3411e5f153d7cbf8422dd8efee60da15af",
};

export const cacheDir = () => process.env.GUEST_CLI_CACHE || join(tmpdir(), "regional-guest-cli");
export const claudePath = (dir) => join(dir, `claude-${CLAUDE.version}`);
