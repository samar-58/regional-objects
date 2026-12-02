// The client owns the model loop. Only the bridge reads its scoped HTTP credential.
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { z } from "zod";

const server = new McpServer({ name: "regional-objects", version: "0.1.0" });
const id = z.string().regex(/^[A-Za-z0-9_-]{1,64}$/);
const base = new URL(process.env.REGIONAL_URL ?? "http://127.0.0.1:8080");
const object = id.parse(process.env.REGIONAL_OBJECT);
const token = process.env.REGIONAL_TOKEN;
if (!token || base.username || base.password || base.search || base.hash ||
    (base.protocol !== "https:" && !(base.protocol === "http:" &&
        ["127.0.0.1", "[::1]", "localhost"].includes(base.hostname)))) {
  throw new Error("Configure a scoped REGIONAL_TOKEN and an HTTPS or loopback REGIONAL_URL.");
}
const root = new URL(`/v1/agent/${object}`, base);
const path = z.string().min(1).max(240);
const bounded = z.string().max(4096);
const tool = z.discriminatedUnion("op", [
  z.object({ op: z.literal("exec"), command: bounded.min(1) }).strict(),
  z.object({ op: z.literal("write_file"), path, content: bounded }).strict(),
  z.object({ op: z.literal("read_file"), path }).strict(),
  z.object({ op: z.literal("delete_file"), path }).strict(),
  z.object({ op: z.literal("request_approval"), prompt: bounded.min(1) }).strict(),
]);

async function request(body) {
  const response = await fetch(body ? root.href + "/events" : root, {
    method: body ? "POST" : "GET",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: body ? JSON.stringify(body) : undefined,
    signal: AbortSignal.timeout(10000), redirect: "error",
  });
  if (!response.ok) {
    const error = await response.json().catch(() => ({}));
    throw new Error(`Regional Objects HTTP ${response.status}: ${error.message ?? response.statusText}`);
  }
  return response.json();
}

function reply(value) {
  return { content: [{ type: "text", text: JSON.stringify(value) }] };
}

server.registerTool("regional_run", {
  description: "Queue 1–8 ordered tools in this object's durable workspace. Use a fresh run_id for new work and the same ID and tools to retry. Put approval last. Use regional_status for results.",
  inputSchema: { run_id: id, tools: z.array(tool).min(1).max(8) },
}, async ({ run_id, tools }) => {
  const receipt = await request({ event_id: run_id, command: { op: "run_tools", run_id, tools } });
  return reply(receipt.reply);
});

server.registerTool("regional_status", {
  description: "Read one run and its ordered tool results. An awaiting approval or an unknown outcome needs a decision before progress can continue.",
  inputSchema: { run_id: id },
}, async ({ run_id }) => {
  const state = await request();
  const run = state.runs.find((r) => r.run_id === run_id);
  if (!run) throw new Error("Unknown run ID in this object.");
  const calls = state.calls.filter((c) => c.run_id === run_id).map(
    ({ call_id, kind, status, result }) => ({ call_id, kind, status, result }));
  return reply({ run_id, status: run.status, calls });
});

await server.connect(new StdioServerTransport());
