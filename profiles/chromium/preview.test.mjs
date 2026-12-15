// Run the unmodified guest entrypoint against a fake Chromium pipe in a child process.
import assert from "node:assert/strict";
import childProcess from "node:child_process";
import { EventEmitter } from "node:events";
import fs, { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import path from "node:path";
import { PassThrough } from "node:stream";
import test from "node:test";
import { fileURLToPath } from "node:url";

const url = "https://preview.invalid/";

function fakeBrowser(executable, args) {
  assert.equal(executable, "/opt/tool/bin/chromium");
  assert.ok(args.includes("--remote-debugging-pipe"));
  const input = new PassThrough();
  const output = new PassThrough();
  const child = new EventEmitter();
  child.stdio = [null, null, null, input, output];
  child.kill = () => child.emit("exit", null, "SIGKILL");
  const reply = message => output.write(JSON.stringify(message) + "\0");
  let width, worldName, frameId, pending, count = 0;
  const safeguards = new Set();

  function command({ id, method, params: p, sessionId }) {
    const event = (method, params) => reply({ method, params, sessionId });
    const result = {};
    switch (method) {
      case "Browser.getVersion":
        if (process.env.FAIL_LAUNCH) return reply({ id, error: { message: "launch failed" } });
        break;
      case "Target.createBrowserContext":
        safeguards.clear();
        result.browserContextId = "context-" + ++count;
        break;
      case "Browser.setDownloadBehavior":
        assert.equal(p.behavior, "deny");
        safeguards.add("downloads");
        break;
      case "Network.setBypassServiceWorker":
        if (p.bypass) safeguards.add("service workers");
        break;
      case "Fetch.enable":
        if (p.patterns.some(rule => rule.urlPattern === "*")) safeguards.add("requests");
        break;
      case "Target.createTarget":
        assert.equal(p.browserContextId, "context-" + count);
        frameId = result.targetId = "page-" + count;
        event("Target.attachedToTarget", { sessionId: "session-" + count,
          targetInfo: { type: "page", targetId: frameId, browserContextId: p.browserContextId } });
        break;
      case "Page.addScriptToEvaluateOnNewDocument":
        if (p.worldName) worldName = p.worldName;
        break;
      case "Emulation.setDeviceMetricsOverride":
        width = p.width;
        break;
      case "Page.navigate": {
        assert.deepEqual(safeguards, new Set(["downloads", "service workers", "requests"]));
        result.loaderId = frameId;
        event("Runtime.executionContextCreated", { context: { id: 1, name: worldName, auxData: { frameId } } });
        const requests = [["main", url, "GET"]];
        if (width === 375) {
          requests.push(["external", "https://external.invalid/", "GET"], ["post", url, "POST"],
            ["missing", url + "missing.png", "GET"]);
          event("Runtime.consoleAPICalled", { type: "error", args: [{ value: "mobile issue" }] });
          event("Runtime.exceptionThrown", { exceptionDetails: { exception: { description: "Error: broken" } } });
        }
        pending = new Set(requests.map(([id]) => id));
        for (const [requestId, url, method] of requests)
          event("Fetch.requestPaused", { requestId, request: { url, method } });
        break;
      }
      case "Fetch.failRequest":
      case "Fetch.fulfillRequest":
        assert.ok(pending.delete(p.requestId));
        if (p.requestId === "main") {
          assert.equal(p.responseCode, 200);
          assert.equal(Buffer.from(p.body, "base64").toString(), "fixture");
          event("Network.responseReceived", { frameId, loaderId: frameId, type: "Document", response: { status: 200 } });
        } else if (p.requestId === "missing") assert.equal(p.responseCode, 404);
        else assert.equal(method, "Fetch.failRequest");
        if (!pending.size) event("Page.lifecycleEvent", { frameId, loaderId: frameId, name: "load" });
        break;
      case "Page.getFrameTree":
        result.frameTree = { frame: { url } };
        break;
      case "Runtime.evaluate":
        assert.equal(p.contextId, 1, "layout and screenshot preparation must use the isolated world");
        result.result = { value: { title: "Fixture", overflow: Math.max(0, 400 - width), clipped: [] } };
        break;
      case "Page.captureScreenshot":
        result.data = Buffer.from(String(width)).toString("base64");
        break;
      case "Target.disposeBrowserContext":
        console.log("disposed", p.browserContextId);
        break;
      case "Browser.close":
        console.log("closed");
        setImmediate(() => child.emit("exit", 0, null));
        break;
    }
    reply({ id, result, sessionId });
  }

  let tail = "";
  input.setEncoding("utf8").on("data", chunk => {
    const frames = (tail + chunk).split("\0");
    tail = frames.pop();
    for (const frame of frames) setImmediate(command, JSON.parse(frame));
  });
  return child;
}

async function run(t, failLaunch = false) {
  const cwd = await mkdtemp(path.join(tmpdir(), "preview-test-"));
  t.after(() => rm(cwd, { recursive: true, force: true }));
  await mkdir(path.join(cwd, "dist"));
  await writeFile(path.join(cwd, "dist/index.html"), "fixture");
  const script = fileURLToPath(new URL("./preview.mjs", import.meta.url));
  const result = childProcess.spawnSync(process.execPath, [
    "--import", import.meta.url + "#stub", script, "dist", "/", "run", "a".repeat(64),
  ], { cwd, encoding: "utf8", timeout: 10000, env: { ...process.env, FAIL_LAUNCH: failLaunch ? "1" : "" } });
  assert.ifError(result.error);
  const read = name => readFile(path.join(cwd, name), "utf8");
  return { ...result, read };
}

if (import.meta.url.endsWith("#stub")) {
  // Only the subprocess sees the fake browser and temporary workspace.
  childProcess.spawn = fakeBrowser;
  const temp = fs.mkdtemp;
  fs.mkdtemp = prefix => temp(path.join(process.cwd(), path.basename(prefix)));
  const join = path.join;
  path.join = (root, ...parts) => join(root === "/work" ? process.cwd() : root, ...parts);
  syncBuiltinESMExports();
} else {
  test("isolates all three captures, rejects offline requests and preserves diagnostics", async t => {
    const { status, stdout, stderr, read } = await run(t);
    assert.equal(status, 1, stderr);
    const { pages } = JSON.parse(await read(".regional-preview/report.json"));
    assert.deepEqual(pages.map(p => [p.width, p.overflow, p.errors.length]), [[375, 25, 5], [768, 0, 0], [1280, 0, 0]]);
    assert.deepEqual(pages[0].errors.sort(), [
      "Blocked offline request https://external.invalid", "Blocked offline request https://preview.invalid",
      "Missing static asset /missing.png", "mobile issue", "broken",
    ].sort());
    for (const page of pages) assert.equal(await read(page.image), String(page.width));
    assert.deepEqual(stdout.match(/disposed context-\d+|closed/g),
      ["disposed context-1", "disposed context-2", "disposed context-3", "closed"]);
  });

  test("a failed browser handshake returns unsupported without a report", async t => {
    const { status, stderr, read } = await run(t, true);
    assert.equal(status, 78, stderr);
    assert.match(stderr, /launch failed/);
    await assert.rejects(read(".regional-preview/report.json"), { code: "ENOENT" });
  });
}
