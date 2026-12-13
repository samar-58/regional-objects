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
import { LIMITS, RunnerError, parseRequest } from "./protocol.mjs";
import { parseArgs, run } from "./runner.mjs";

// Only the final result may reach stdout: route every console method to stderr.
for (const m of ["log", "info", "debug", "warn", "dir", "table", "trace"]) console[m] = console.error;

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

function fail(err) {
  const e = err instanceof RunnerError ? err : new RunnerError("guest_failure", String(err?.stack ?? err), "run");
  try {
    writeSync(2, JSON.stringify({ error: e.code, message: e.message }) + "\n");
  } catch {}
  // Before boot there is no guest to stop. Let Node drain V8's compilation
  // tasks. Forcing exit here can hang while joining a background compiler.
  if (e.kind === "request") process.exitCode = 2;
  else process.exit(3);
}

process.on("uncaughtException", fail);
process.on("unhandledRejection", fail);

try {
  const opts = parseArgs(process.argv.slice(2));
  // Nothing from the host environment is needed past this point; drop it.
  for (const k of Object.keys(process.env)) delete process.env[k];
  const request = parseRequest(await readStdin());
  const line = await run(opts, request, line => process.stderr.write(line));
  await new Promise((resolve, reject) => process.stdout.write(line + "\n", (error) => error ? reject(error) : resolve()));
  process.exit(0);
} catch (err) {
  fail(err);
}
