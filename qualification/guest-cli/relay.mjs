// The only live upstream is Anthropic. Guest headers, URLs and redirect targets
// cannot select another destination or credential.
import http from "node:http";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";

const endpoint = "https://api.anthropic.com/v1/messages";
export function messagesRelay(apiKey, guestToken, send = fetch) {
  let submissions = 0;
  const statuses = [];
  let reportAuthFailure;
  const authFailure = new Promise(resolve => { reportAuthFailure = resolve; });
  const server = http.createServer(async (req, res) => {
    const reject = (code, message) => {
      res.writeHead(code, {"content-type": "application/json"});
      res.end(JSON.stringify({type:"error", error:{type:"api_error", message}}));
    };
    if (req.method !== "POST" || !["/v1/messages", "/v1/messages?beta=true"].includes(req.url)) {
      return reject(404, "Unsupported model route");
    }
    if (req.headers["x-api-key"] !== guestToken) return reject(403, "Invalid guest credential");
    const abort = new AbortController();
    res.once("close", () => abort.abort());
    try {
      const chunks = [];
      let size = 0;
      for await (const chunk of req) {
        size += chunk.length;
        if (size > 1024 * 1024) return reject(413, "Model request exceeds 1 MiB");
        chunks.push(chunk);
      }
      if (submissions >= 6) return reject(429, "Run request limit reached");
      const body = Buffer.concat(chunks);
      let message;
      try { message = JSON.parse(body); } catch { return reject(400, "Invalid Messages request"); }
      if (!Number.isInteger(message?.max_tokens) || message.max_tokens < 1 || message.max_tokens > 4096) {
        return reject(400, "Run output limit is 4096 tokens per request");
      }
      submissions++;
      const headers = {"content-type":"application/json", "anthropic-version":"2023-06-01", "x-api-key":apiKey};
      if (req.headers["anthropic-beta"]) headers["anthropic-beta"] = req.headers["anthropic-beta"];
      const response = await send(endpoint + (req.url.endsWith("?beta=true") ? "?beta=true" : ""), {
        method:"POST", headers, body, redirect:"error",
        signal:AbortSignal.any([abort.signal, AbortSignal.timeout(120000)]),
      });
      statuses.push(response.status);
      if (response.status === 401 || response.status === 403) reportAuthFailure(response.status);
      if (!response.ok) {
        await response.body?.cancel();
        return reject(response.status, `Anthropic returned HTTP ${response.status}`);
      }
      res.writeHead(response.status, {"content-type":response.headers.get("content-type") || "text/event-stream"});
      if (response.body) await pipeline(Readable.fromWeb(response.body), res);
      else res.end();
    } catch {
      if (!res.headersSent && !res.destroyed) reject(502, "Anthropic request could not be completed");
      else res.destroy();
    }
  });
  return {server, statuses, authFailure};
}
