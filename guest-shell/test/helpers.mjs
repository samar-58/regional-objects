import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

export const BIN = process.env.REGIONAL_TEST_GUEST_BIN || fileURLToPath(new URL("../bin/guest-shell", import.meta.url));

/**
 * Run the real entry point as the worker would: a fresh process, the request on stdin.
 * `input` is a request object or raw bytes/string. `env` is the whole child environment.
 */
export function invoke(input, { args = [], env = { PATH: process.env.PATH }, timeoutMs = 60_000 } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(BIN, args, { env, stdio: ["pipe", "pipe", "pipe"] });
    const out = [];
    const err = [];
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error("runner did not exit in time"));
    }, timeoutMs);
    child.stdout.on("data", (c) => out.push(c));
    child.stderr.on("data", (c) => err.push(c));
    child.on("error", reject);
    child.on("close", (code) => {
      clearTimeout(timer);
      const stdout = Buffer.concat(out).toString("utf8");
      const stderr = Buffer.concat(err).toString("utf8");
      const lastErr = stderr.trim().split("\n").at(-1) ?? "";
      let error;
      try {
        error = JSON.parse(lastErr);
      } catch {}
      resolve({ code, stdout, stderr, error, result: code === 0 ? JSON.parse(stdout) : undefined });
    });
    child.stdin.on("error", () => {}); // the runner may exit before reading everything
    child.stdin.end(typeof input === "string" || Buffer.isBuffer(input) ? input : JSON.stringify(input));
  });
}
