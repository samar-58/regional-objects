import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";

const client = new Client({ name: "external-agent-smoke", version: "1" });
const env = Object.fromEntries(["REGIONAL_TOKEN", "REGIONAL_URL", "REGIONAL_OBJECT"].map(k => [k,process.env[k]]));
await client.connect(new StdioClientTransport({
  command: process.execPath, args: [fileURLToPath(new URL("server.mjs", import.meta.url))], env,
}));
async function call(name, args) {
  const result = await client.callTool({ name, arguments: args });
  assert.ok(!result.isError, result.content[0]?.text);
  return JSON.parse(result.content[0].text);
}
try {
  assert.deepEqual((await client.listTools()).tools.map(t => t.name).sort(), ["regional_cancel","regional_receipt","regional_run","regional_status"]);
  const run_id = "sdk-sort";
  const batch = {run_id, tools: [
    {op:"write_file",path:"names.txt",content:"pear\napple\n"},
    {op:"exec",command:"sort names.txt > sorted.txt"},
    {op:"read_file",path:"sorted.txt"},
  ]};
  const accepted = await call("regional_run", batch);
  assert.equal(accepted.run_id, run_id);
  const admission = await call("regional_receipt", { event_id: run_id });
  assert.equal(admission.event_id, run_id);
  assert.deepEqual(admission.reply, accepted);
  assert.deepEqual(await call("regional_run", batch), accepted);
  assert.deepEqual(await call("regional_receipt", { event_id: run_id }), admission);
  const missing = await client.callTool({ name: "regional_receipt", arguments: { event_id: "missing" } });
  assert.equal(missing.isError, true);
  assert.match(missing.content[0].text, /HTTP 404/);
  const deadline = Date.now() + 40000;
  while (true) {
    const state = await call("regional_status", {run_id});
    if (state.status === "completed") {
      assert.equal(state.calls[1].result.exit_code, 0);
      assert.equal(state.calls[2].result.content, "apple\npear\n");
      console.log("PASS external MCP client wrote, sorted and read the durable workspace");
      break;
    }
    assert.ok(state.status === "active" && Date.now() < deadline, JSON.stringify(state));
    await new Promise(resolve => setTimeout(resolve, 400));
  }
  const parked = "sdk-approval";
  await call("regional_run", {
    run_id: parked, tools: [{ op: "request_approval", prompt: "Proceed with the edit?" }],
  });
  const waiting = await call("regional_status", { run_id: parked });
  assert.equal(waiting.status, "active");
  assert.equal(waiting.calls[0].status, "awaiting");
  assert.deepEqual(waiting.pending_approval, {call_id: parked + ":1", prompt: "Proceed with the edit?"});
  const cancel = { run_id: parked, event_id: "sdk-approval-cancel" };
  const cancelled = await call("regional_cancel", cancel);
  assert.deepEqual(cancelled, { run_id: parked, status: "cancelled" });
  const cancellation = await call("regional_receipt", { event_id: cancel.event_id });
  assert.equal(cancellation.event_id, cancel.event_id);
  assert.deepEqual(cancellation.reply, cancelled);
  assert.deepEqual(await call("regional_cancel", cancel), cancelled);
  const stopped = await call("regional_status", { run_id: parked });
  assert.equal(stopped.pending_approval, undefined);
  assert.equal(stopped.status, "cancelled");
  assert.equal(stopped.calls[0].status, "cancelled");
  const finished = await call("regional_cancel", { run_id, event_id: "cancel-finished-sort" });
  assert.equal(finished.status, "completed");
  console.log("PASS external MCP client cancelled a parked run and replayed its decision");
} finally {
  await client.close();
}
