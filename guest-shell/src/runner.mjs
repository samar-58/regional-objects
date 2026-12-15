import { createKernel } from "./sdk.mjs";
import { LIMITS, RunnerError, validateFiles, boundedText, decodeFile, encodeResult } from "./protocol.mjs";
import { LimitedFs } from "./limited-fs.mjs";

const GUEST_ROOT = "/work";
const GUEST_ENV = Object.freeze({
  HOME: "/tmp",
  PATH: "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
  TERM: "dumb",
  LANG: "C.UTF-8",
});
// The minimal initrd ships with only root. Add the workspace owner in the
// disposable guest and drop privileges before interpreting any caller text.
// The command stays a positional argument across both shells.
const BUSYBOX_EXEC = `exec 2>&1 </dev/null
echo 'user:x:1000:1000:user:/tmp:/bin/sh' >> /etc/passwd || exit 125
echo 'user:x:1000:' >> /etc/group || exit 125
exec setpriv --no-new-privs su -s /bin/sh user -c 'eval "$1"' sh "$1"`;
const DEFAULTS = { timeoutMs: 20_000, memoryMiB: 64, jit: true };
/** Captured stdout+stderr beyond this kills the command and fails the run. */
const MAX_CAPTURE_BYTES = 1024 * 1024;
const MAX_LOG_BYTES = 16 * 1024;

export function parseArgs(argv) {
  const opts = { ...DEFAULTS };
  for (const arg of argv) {
    if (arg === "--no-jit") {
      opts.jit = false;
      continue;
    }
    const m = /^--(timeout-ms|memory-mib)=(\d{1,7})$/.exec(arg);
    if (!m) throw new RunnerError("invalid_request", `unknown argument ${JSON.stringify(arg)}`);
    const n = Number(m[2]);
    if (m[1] === "timeout-ms") {
      if (n < 100 || n > 600_000) throw new RunnerError("invalid_request", "--timeout-ms must be 100..600000");
      opts.timeoutMs = n;
    } else {
      if (n < 32 || n > 512) throw new RunnerError("invalid_request", "--memory-mib must be 32..512");
      opts.memoryMiB = n;
    }
  }
  return opts;
}

/** Walk /work into a validated file map. Directories are implied by keys; empty ones are dropped. */
function collectFiles(fs) {
  const files = Object.create(null);
  let count = 0;
  const walk = (dir, prefix) => {
    for (const entry of fs.readdir(dir)) {
      const rel = prefix ? `${prefix}/${entry.name}` : entry.name;
      const abs = `${dir === "/" ? "" : dir}/${entry.name}`;
      const attr = fs.getattr(abs);
      if (attr.type === "dir") {
        walk(abs, rel);
      } else if (attr.type === "file") {
        if (++count > LIMITS.maxFiles) {
          throw new RunnerError("file_limit", `the command left more than ${LIMITS.maxFiles} files`, "run");
        }
        if ((attr.size ?? 0) > LIMITS.maxFileBytes) {
          throw new RunnerError("file_limit", `output file ${rel} exceeds ${LIMITS.maxFileBytes} bytes`, "run");
        }
        files[rel] = decodeFile(rel, fs.readFile(abs));
      } else {
        throw new RunnerError("unsupported_entry", `output entry ${rel} is a ${attr.type}, not a regular file`, "run");
      }
    }
  };
  walk("/", "");
  return validateFiles(files, "output");
}

function populate(fs, request) {
  for (const [path, text] of request.files) fs.writeFile(`/${path}`, text);
}

// Only the embedded BusyBox host can defer receiving a request until boot.
export async function run(opts, input, log, mounted = null, toolchain = null) {
  const fs = mounted ?? new LimitedFs();
  const preboot = typeof input === "function";
  let request = preboot ? null : input;
  if (!preboot) populate(fs, request);

  // The embedded host can supply a verified offline profile. The request
  // protocol cannot select a profile, attach devices or provide host paths.
  const mounts = preboot ? {} : { [GUEST_ROOT]: fs };
  if (toolchain) mounts["/opt/tool"] = { fs: toolchain.tools, readOnly: true };
  let logged = 0;
  const vm = await createKernel({
    memoryMiB: toolchain?.memoryMiB ?? opts.memoryMiB,
    jit: opts.jit,
    mounts,
    distro: toolchain?.distro,
    log: (msg) => {
      if (logged >= MAX_LOG_BYTES) return;
      const line = `[unkernel] ${msg}\n`;
      logged += line.length;
      log(line);
    },
  }, toolchain?.timings).catch((err) => {
    throw new RunnerError("guest_failure", `guest failed to boot: ${err?.message ?? err}`, "run");
  });

  let res;
  try {
    if (preboot) {
      // Do not mount even a placeholder. Linux could cache stale lookups
      // or contact the workspace before the worker has assigned a claim.
      const boot = await vm.exec("sh", ["-c", "true"], {
        cwd: "/", env: GUEST_ENV, signal: AbortSignal.timeout(DEFAULTS.timeoutMs),
      });
      if (boot.exitCode !== 0) throw new RunnerError("guest_failure", "guest failed to start", "run");
      request = input();
      populate(fs, request);
      await vm.mount(GUEST_ROOT, fs);
    }
    const start = toolchain && performance.now();
    // `exec 2>&1` interleaves stderr into stdout in order; the command is passed as $1 so
    // its text reaches the shell unchanged.
    res = await vm.exec("sh", ["-c", toolchain ? 'exec 2>&1 </dev/null; eval "$1"' : BUSYBOX_EXEC, "sh", request.command], {
      cwd: GUEST_ROOT,
      user: toolchain ? "user" : undefined,
      env: toolchain ? { ...GUEST_ENV, HOME: "/home/user", PATH: "/opt/tool/bin:/usr/bin:/bin" } : GUEST_ENV,
      encoding: "buffer",
      maxBuffer: MAX_CAPTURE_BYTES,
      signal: AbortSignal.timeout(opts.timeoutMs),
    });
    if (toolchain) {
      toolchain.timings.commandMs = Math.round(performance.now() - start);
      toolchain.timings.workspaceRequests = vm.mounts.get(GUEST_ROOT).stats.requests;
      toolchain.timings.toolBytesRead = vm.mounts.get("/opt/tool").stats.bytesRead;
    }
  } catch (err) {
    if (err instanceof RunnerError) throw err;
    const code = err?.code;
    if (code === "ABORTED" || err?.name === "TimeoutError") {
      throw new RunnerError("timeout", `command exceeded ${opts.timeoutMs} ms`, "run");
    }
    if (code === "ENOBUFS") {
      throw new RunnerError("output_limit", `command output exceeded ${MAX_CAPTURE_BYTES} bytes`, "run");
    }
    throw new RunnerError("guest_failure", `guest exec failed: ${err?.message ?? err}`, "run");
  } finally {
    await Promise.resolve(vm.stop()).catch(() => {});
  }

  const exitCode = res.exitCode ?? 128 + (res.signal ?? 0);
  const output = new Uint8Array(res.stdout.length + res.stderr.length);
  output.set(res.stdout);
  output.set(res.stderr, res.stdout.length);
  const text = boundedText(output);
  return encodeResult({ text, exitCode, files: mounted ? [] : collectFiles(fs) });
}
