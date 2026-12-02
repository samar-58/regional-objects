// Guest shell runner: one disposable process per invocation.
//
// Reads one JSON request on stdin, boots an offline unkernel Linux guest with the request's
// files in an in-memory /work, runs `sh -c command` there, and writes exactly one JSON
// result to stdout. The guest gets no network device, no host commands, no host mounts and
// no host environment. Any failure writes nothing to stdout, one JSON line to stderr, and
// exits non-zero (2: request rejected before the guest ran; 3: the run failed).
//
// Run it through bin/guest-shell, which adds the Node flags this file relies on.
import { writeSync } from "node:fs";
import { createKernel } from "unkernel";
import { LIMITS, RunnerError, parseRequest, validateFiles, boundedText, decodeFile, encodeResult } from "./protocol.mjs";
import { LimitedFs } from "./limited-fs.mjs";

const GUEST_ROOT = "/work";
const GUEST_ENV = Object.freeze({
  HOME: "/root",
  PATH: "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
  TERM: "dumb",
  LANG: "C.UTF-8",
});
const DEFAULTS = { timeoutMs: 20_000, memoryMiB: 64 };
/** Captured stdout+stderr beyond this kills the command and fails the run. */
const MAX_CAPTURE_BYTES = 1024 * 1024;
const MAX_LOG_BYTES = 16 * 1024;

// Only the final result may reach stdout: route every console method to stderr.
for (const m of ["log", "info", "debug", "warn", "dir", "table", "trace"]) console[m] = console.error;

function parseArgs(argv) {
  const opts = { ...DEFAULTS };
  for (const arg of argv) {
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

async function readStdin() {
  const chunks = [];
  let total = 0;
  for await (const chunk of process.stdin) {
    total += chunk.length;
    if (total > LIMITS.maxRequestBytes) {
      throw new RunnerError("invalid_request", `request exceeds ${LIMITS.maxRequestBytes} bytes`);
    }
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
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

async function run(opts, request) {
  const fs = new LimitedFs();
  for (const [path, text] of request.files) fs.writeFile(`/${path}`, text);

  let logged = 0;
  const vm = await createKernel({
    memoryMiB: opts.memoryMiB,
    mounts: { [GUEST_ROOT]: fs },
    // Explicitly none of: net, commands, distro, disks, display, sound, camera, serial, usb, gpu.
    log: (msg) => {
      if (logged >= MAX_LOG_BYTES) return;
      const line = `[unkernel] ${msg}\n`;
      logged += line.length;
      process.stderr.write(line);
    },
  }).catch((err) => {
    throw new RunnerError("guest_failure", `guest failed to boot: ${err?.message ?? err}`, "run");
  });

  let res;
  try {
    // `exec 2>&1` interleaves stderr into stdout in order; the command is passed as $1 so
    // its text reaches the shell unchanged.
    res = await vm.exec("sh", ["-c", 'exec 2>&1 </dev/null; eval "$1"', "sh", request.command], {
      cwd: GUEST_ROOT,
      env: GUEST_ENV,
      encoding: "buffer",
      maxBuffer: MAX_CAPTURE_BYTES,
      signal: AbortSignal.timeout(opts.timeoutMs),
    });
  } catch (err) {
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
  const text = boundedText(Buffer.concat([Buffer.from(res.stdout), Buffer.from(res.stderr)]));
  return encodeResult({ text, exitCode, files: collectFiles(fs) });
}

function fail(err) {
  const e = err instanceof RunnerError ? err : new RunnerError("guest_failure", String(err?.stack ?? err), "run");
  try {
    writeSync(2, JSON.stringify({ error: e.code, message: e.message }) + "\n");
  } catch {}
  process.exit(e.kind === "request" ? 2 : 3);
}

process.on("uncaughtException", fail);
process.on("unhandledRejection", fail);

try {
  const opts = parseArgs(process.argv.slice(2));
  // Nothing from the host environment is needed past this point; drop it.
  for (const k of Object.keys(process.env)) delete process.env[k];
  const request = parseRequest(await readStdin());
  const line = await run(opts, request);
  await new Promise((resolve, reject) => process.stdout.write(line + "\n", (error) => error ? reject(error) : resolve()));
  process.exit(0);
} catch (err) {
  fail(err);
}
