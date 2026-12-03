import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";

test("regional_run validates workspace tools and forwards the ordered batch", async (t) => {
  const run_id = "workspace-fixture";
  const requests = [];
  const http = createServer(async (req, res) => {
    let body = "";
    req.setEncoding("utf8");
    for await (const chunk of req) body += chunk;
    requests.push({ method: req.method, path: req.url, body: JSON.parse(body) });
    res.setHeader("Content-Type", "application/json");
    res.end(JSON.stringify({ reply: { run_id } }));
  });
  http.listen(0, "127.0.0.1");
  await once(http, "listening");
  const client = new Client({ name: "workspace-fixture", version: "1" });
  t.after(async () => {
    try {
      await client.close();
    } finally {
      await new Promise(resolve => http.close(resolve));
    }
  });
  await client.connect(new StdioClientTransport({
    command: process.execPath,
    args: [fileURLToPath(new URL("server.mjs", import.meta.url))],
    env: {
      REGIONAL_OBJECT: "fixture",
      REGIONAL_TOKEN: "fixture-token",
      REGIONAL_URL: `http://127.0.0.1:${http.address().port}`,
    },
  }));
  const run = tools => client.callTool({ name: "regional_run", arguments: { run_id, tools } });
  const limit = "é".repeat(2048);
  const edit = { op: "edit_file", path: "notes/draft.txt", old_text: limit, new_text: "" };
  const tools = [{ op: "list_files" }, { ...edit, old_text: "draft", new_text: limit }, edit];
  const response = await run(tools);
  assert.ok(!response.isError, response.content[0]?.text);
  assert.deepEqual(JSON.parse(response.content[0].text), { run_id });
  assert.deepEqual(requests, [{
    method: "POST", path: "/v1/agent/fixture/events",
    body: { event_id: run_id, command: { op: "run_tools", run_id, tools } },
  }]);

  for (const invalid of [
    { op: "list_files", path: "notes" },
    { ...edit, replace_all: true },
    { ...edit, old_text: "" },
    { ...edit, old_text: limit + "x" },
    { ...edit, new_text: limit + "x" },
  ]) {
    const result = await run([invalid]);
    assert.equal(result.isError, true);
    assert.match(result.content[0].text, /Invalid arguments for tool regional_run/);
  }
  assert.equal(requests.length, 1, "invalid tool reached the HTTP endpoint");
});
