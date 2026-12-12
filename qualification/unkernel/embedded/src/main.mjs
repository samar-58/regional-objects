import { tree } from "./tree.mjs";
import { parseArgs, run } from "./runner.mjs";
import { parseRequest, RunnerError } from "./protocol.mjs";

const { core } = Deno;
try {
  const args = core.ops.op_args();
  const mounted = args[0] === "--tree" ? tree : null;
  const options = parseArgs(mounted ? args.slice(1) : args);
  const request = parseRequest(core.ops.op_request());
  const result = await run(options, request, line => core.print(line, true), mounted);
  core.ops.op_result(0, result);
} catch (err) {
  const e = err instanceof RunnerError ? err : new RunnerError("guest_failure", String(err.stack ?? err), "run");
  core.ops.op_result(e.kind === "request" ? 2 : 3, JSON.stringify({ error: e.code, message: e.message }));
}
