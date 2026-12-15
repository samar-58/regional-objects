import { tree, firstRequest, workspaceRpcMs } from "./tree.mjs";
import { offlineToolchain } from "./sdk.mjs";
import { parseArgs, run } from "./runner.mjs";
import { parseRequest, RunnerError } from "./protocol.mjs";

const { core } = Deno;
try {
  const args = core.ops.op_args();
  const mounted = args[0] === "--tree" ? tree : null;
  const toolchain = offlineToolchain();
  const measure = toolchain && args.at(-1) === "--node-metrics";
  if (measure) args.pop();
  const preboot = args.indexOf("--preboot");
  if (preboot !== -1) args.splice(preboot, 1);
  const options = parseArgs(mounted ? args.slice(1) : args);
  const receive = () => parseRequest(core.ops.op_request());
  const request = preboot === -1 ? receive() : receive;
  const start = performance.now();
  let result = await run(options, request, line => core.print(line, true), mounted, toolchain);
  if (measure) {
    const timings = toolchain.timings;
    timings.workspaceRpcUs = Math.round(workspaceRpcMs * 1000);
    timings.imageRpcUs = Math.round(timings.imageRpcUs);
    timings.firstWorkspaceMs = firstRequest == null ? null : Math.round(firstRequest - start);
    result = JSON.stringify({ ...JSON.parse(result), timings });
  }
  core.ops.op_result(0, result);
} catch (err) {
  const e = err instanceof RunnerError ? err : new RunnerError("guest_failure", String(err.stack ?? err), "run");
  core.ops.op_result(e.kind === "request" ? 2 : 3, JSON.stringify({ error: e.code, message: e.message }));
}
