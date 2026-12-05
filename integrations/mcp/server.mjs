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
const editText = (minLength) => bounded.min(minLength).refine(
  text => Buffer.byteLength(text, "utf8") <= 4096, "Expected at most 4096 UTF-8 bytes",
);
const tool = z.discriminatedUnion("op", [
  z.object({ op: z.literal("github_read_file"), path }).strict(),
  z.object({ op: z.literal("github_checks"), sha: z.string().regex(/^[0-9a-fA-F]{40}$/) }).strict(),
  z.object({ op: z.literal("github_create_branch") }).strict(),
  z.object({ op: z.literal("github_write_file"), path, content: bounded, message: z.string().min(1).max(1024) }).strict(),
  z.object({ op: z.literal("github_open_pr"), title: z.string().min(1).max(256), body: bounded }).strict(),
  z.object({ op: z.literal("exec"), command: bounded.min(1) }).strict(),
  z.object({ op: z.literal("write_file"), path, content: bounded }).strict(),
  z.object({ op: z.literal("list_files") }).strict().describe("List sorted workspace-relative file paths"),
  z.object({ op: z.literal("edit_file"), path, old_text: editText(1), new_text: editText(0) }).strict()
    .describe("Replace one unique literal match. Each text may use up to 4096 UTF-8 bytes. An empty replacement deletes the match."),
  z.object({ op: z.literal("read_file"), path }).strict(),
  z.object({ op: z.literal("delete_file"), path }).strict(),
  z.object({ op: z.literal("request_approval"), prompt: bounded.min(1) }).strict(),
]);

async function request(resource, body) {
  const response = await fetch(root.href + resource, {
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
  const receipt = await request("/events", { event_id: run_id, command: { op: "run_tools", run_id, tools } });
  return reply(receipt.reply);
});

server.registerTool("regional_status", {
  description: "Read one run and its ordered tool results. When pending_approval is present, show its prompt to the human reviewer. An unknown external outcome requires reconciliation.",
  inputSchema: { run_id: id },
}, async ({ run_id }) => {
  return reply(await request(`/runs/${run_id}`));
});

server.registerTool("regional_receipt", {
  description: "Look up a retained public event receipt after a lost response. Supply the run_id for a regional_run submission or the event_id for regional_cancel. This read never dispatches work.",
  inputSchema: { event_id: id },
  annotations: { readOnlyHint: true },
}, async ({ event_id }) => {
  return reply(await request(`/receipts/${event_id}`));
});

server.registerTool("regional_cancel", {
  description: "Cancel a named run. Supply a fresh event_id distinct from the run ID and reuse that event_id when retrying the cancellation. Already-started external actions may need reconciliation.",
  inputSchema: { run_id: id, event_id: id },
}, async ({ run_id, event_id }) => {
  if (event_id === run_id) throw new Error("Use a cancellation event_id distinct from the run_id.");
  const receipt = await request("/events", { event_id, command: { op: "cancel", run_id } });
  return reply(receipt.reply);
});

await server.connect(new StdioServerTransport());
