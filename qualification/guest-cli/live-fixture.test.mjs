// Exercise the real CLI and relay with a scripted upstream, without API charges.
import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { fileURLToPath } from "node:url";

async function fixture(url, options) {
  if (new URL(url).origin !== "https://api.anthropic.com" || options.headers["x-api-key"] !== "fixture-host-key") {
    throw new Error("unexpected upstream or key");
  }
  const q = JSON.parse(options.body);
  const nonce = JSON.stringify(q.messages.filter(m => m.role === "user")).match(/NONCE-[0-9a-f]{16}/)?.[0];
  const block = nonce ? {type:"text", text:""} : {type:"tool_use", id:"toolu_read", name:"Read", input:{}};
  const delta = nonce ? {type:"text_delta", text:nonce} : {type:"input_json_delta", partial_json:'{"file_path":"/work/input.txt"}'};
  const events = [
    ["message_start", {message:{type:"message", id:"msg_fixture", role:"assistant", model:q.model, content:[], stop_reason:null, usage:{input_tokens:15,output_tokens:1}}}],
    ["content_block_start", {index:0, content_block:block}], ["content_block_delta", {index:0, delta}], ["content_block_stop", {index:0}],
    ["message_delta", {delta:{stop_reason:nonce?"end_turn":"tool_use", stop_sequence:null}, usage:{output_tokens:5}}], ["message_stop", {}],
  ];
  return new Response(events.map(([type,data]) => `event: ${type}\ndata: ${JSON.stringify({type,...data})}\n\n`).join(""), {headers:{"content-type":"text/event-stream"}});
}

test("credentialed guest launcher completes Read against a fixture upstream", async () => {
  const preload = Buffer.from(`globalThis.fetch = ${fixture.toString()};`).toString("base64");
  const child = spawn(process.execPath, ["--experimental-wasm-jspi","--import",`data:text/javascript;base64,${preload}`,
    fileURLToPath(new URL("./run.mjs",import.meta.url)), "--live"], {
    env:{PATH:process.env.PATH, ...(process.env.GUEST_CLI_CACHE ? {GUEST_CLI_CACHE:process.env.GUEST_CLI_CACHE} : {}),
      ...(process.env.TMPDIR ? {TMPDIR:process.env.TMPDIR} : {})},
    timeout:200000, killSignal:"SIGKILL", stdio:["pipe","pipe","inherit"],
  });
  const exited = once(child, "close");
  child.stdin.end("fixture-host-key");
  let stdout = "";
  for await (const data of child.stdout) stdout += data;
  assert.equal((await exited)[0], 0, stdout);
  const report = JSON.parse(stdout);
  assert.equal(report.pass,true);
  assert.deepEqual(report.upstream_status,[200,200]);
});
