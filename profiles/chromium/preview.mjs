// Runs inside the offline guest. Node drives Chromium over two private pipes.
// Fulfil requests directly from the pinned fork without starting a web server.
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { lstat, mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";

const [directory, path, run_id, head] = process.argv.slice(2);
const origin = "https://preview.invalid";
const output = ".regional-preview";
const widths = [375, 768, 1280];
const pageTimeoutMs = 3500;
const root = join("/work", directory);

async function asset(url) {
  const segments = decodeURIComponent(url.pathname).split("/").filter(Boolean);
  let file = root;
  let info = await lstat(file);
  for (const segment of segments) {
    if (segment === "." || segment === ".." || segment === output ||
        segment.includes("\\") || !info.isDirectory()) throw new Error("Invalid path");
    file = join(file, segment);
    info = await lstat(file);
  }
  if (info.isDirectory()) {
    file = join(file, "index.html");
    info = await lstat(file);
  }
  if (!info.isFile()) throw new Error("Expected a regular file");
  return file;
}

async function layout() {
  await document.fonts.ready;
  const clipped = [];
  const nodes = document.body.querySelectorAll("*");
  if (nodes.length > 25000) throw new Error("Exceeded layout inspection budget");
  for (const el of nodes) {
    if (clipped.length >= 10) break;
    if (!el.clientWidth || !el.clientHeight) continue;
    const style = getComputedStyle(el);
    const clips = (mode) => mode === "hidden" || mode === "clip";
    if ((clips(style.overflowX) && el.scrollWidth > el.clientWidth + 1) ||
        (clips(style.overflowY) && el.scrollHeight > el.clientHeight + 1)) {
      const text = el.innerText?.trim().slice(0, 120);
      if (text) clipped.push(text);
    }
  }
  return {
    title: document.title.slice(0, 180),
    overflow: Math.max(0, document.documentElement.scrollWidth - innerWidth),
    clipped,
  };
}

// Chromium runs as an unprivileged user inside an isolated Linux guest.
// The guest has no network device and does not support a nested sandbox.
// Never run this launcher on the host or expose a debugging socket.
const flags = [
  "--headless", "--no-startup-window", "--no-sandbox", "--remote-debugging-pipe",
  "--disable-background-networking", "--disable-component-update", "--disable-default-apps",
  "--disable-extensions", "--disable-sync", "--no-first-run", "--no-default-browser-check",
  "--disable-breakpad", "--disable-dev-shm-usage", "--disable-background-timer-throttling",
  "--disable-renderer-backgrounding", "--disable-back-forward-cache", "--disable-features=MediaRouter,PaintHolding",
  "--disable-gpu", "--disable-gpu-compositing", "--disable-software-rasterizer",
  "--num-raster-threads=1", "--disable-webgl", "--use-gl=disabled",
  "--force-color-profile=srgb", "--hide-scrollbars", "--mute-audio",
  "--blink-settings=primaryHoverType=2,availableHoverTypes=2,primaryPointerType=4,availablePointerTypes=4",
];

const mime = new Map(Object.entries({
  html: "text/html", htm: "text/html", css: "text/css", txt: "text/plain", xml: "application/xml",
  js: "text/javascript", mjs: "text/javascript", json: "application/json", map: "application/json",
  wasm: "application/wasm", webmanifest: "application/manifest+json", svg: "image/svg+xml",
  png: "image/png", jpeg: "image/jpeg", jpg: "image/jpeg", gif: "image/gif", avif: "image/avif",
  webp: "image/webp", bmp: "image/bmp", ico: "image/x-icon", webm: "video/webm", mp4: "video/mp4",
  mp3: "audio/mpeg", wav: "audio/wav", ogg: "audio/ogg", pdf: "application/pdf",
  woff: "font/woff", woff2: "font/woff2", ttf: "font/ttf", otf: "font/otf",
}));

// Pause targets until interception and diagnostics are installed.
const autoAttach = { autoAttach: true, waitForDebuggerOnStart: true, flatten: true };

async function deadline(task, ms, message) {
  let timer;
  try {
    return await Promise.race([task, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(message)), ms);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

async function launch() {
  const profile = await mkdtemp("/tmp/preview-");
  const child = spawn("/opt/tool/bin/chromium", [...flags, "--user-data-dir=" + profile], {
    stdio: ["ignore", "ignore", "ignore", "pipe", "pipe"],
  });
  // CDP messages are UTF-8 JSON with a NUL delimiter. A 4 MiB PNG fits
  // here after base64 encoding. Bound partial messages and pending replies.
  const maxFrame = 8 * 1024 * 1024;
  const pending = new Map();
  const input = child.stdio[3];
  const output = child.stdio[4];
  let seq = 0, failure;
  const browser = {
    event() {},
    send(method, params = {}, sessionId) {
      if (failure) return Promise.reject(failure);
      if (pending.size >= 1024) return Promise.reject(new Error("Too many pending browser requests"));
      return new Promise((resolve, reject) => {
        const id = ++seq;
        pending.set(id, { resolve, reject, method });
        input.write(JSON.stringify({ id, method, params, sessionId }) + "\0");
      });
    },
    async close() {
      try {
        await deadline(browser.send("Browser.close"), 1000, "Timed out closing Chromium");
      } catch {
        child.kill("SIGKILL");
      }
    },
  };
  function fail(error) {
    if (failure) return;
    failure = error;
    for (const p of pending.values()) p.reject(failure);
    pending.clear();
  }
  for (const source of [child, input, output]) source.on("error", fail);
  output.on("end", () => fail(new Error("Chromium pipe closed")));
  child.on("exit", (code, signal) => fail(new Error("Chromium exited: " + (signal ?? code))));
  let tail = "";
  output.setEncoding("utf8");
  output.on("data", (chunk) => {
    try {
      const frames = (tail + chunk).split("\0");
      tail = frames.pop();
      if (tail.length > maxFrame) throw new Error("Browser frame exceeded budget");
      for (const frame of frames) {
        if (frame.length > maxFrame) throw new Error("Browser frame exceeded budget");
        const msg = JSON.parse(frame);
        if (msg.id) {
          const p = pending.get(msg.id);
          if (!p) continue;
          pending.delete(msg.id);
          if (msg.error) p.reject(new Error(p.method + ": " + msg.error.message));
          else p.resolve(msg.result);
        } else {
          Promise.resolve(browser.event(msg)).catch(fail);
        }
      }
    } catch (error) { fail(error); }
  });
  try {
    await deadline(Promise.all([browser.send("Browser.getVersion"), browser.send("Target.setAutoAttach", autoAttach)]),
      8000, "Chromium launch timed out");
    return browser;
  } catch (error) {
    child.kill("SIGKILL");
    throw error;
  }
}

async function route(send, { requestId, request }, record) {
  const url = new URL(request.url);
  if (url.origin !== origin || request.method !== "GET") {
    record("Blocked offline request " + url.origin);
    return send("Fetch.failRequest", { requestId, errorReason: "Failed" });
  }
  let body, contentType, responseCode;
  try {
    const file = await asset(url);
    body = await readFile(file);
    contentType = mime.get(file.slice(file.lastIndexOf(".") + 1).toLowerCase()) || "application/octet-stream";
    responseCode = 200;
  } catch {
    record("Missing static asset " + url.pathname);
    body = Buffer.from("Not found");
    contentType = "text/plain";
    responseCode = 404;
  }
  return send("Fetch.fulfillRequest", { requestId, responseCode,
    responseHeaders: [{ name: "content-type", value: contentType }, { name: "content-length", value: String(body.length) }],
    body: body.toString("base64"),
  });
}

// Run in an isolated world in every frame. Context disposal follows the screenshot.
async function prepare() {
  const roots = [document];
  for (const root of roots) {
    for (const node of root.querySelectorAll("*")) if (node.shadowRoot) roots.push(node.shadowRoot);
    for (const node of root.querySelectorAll("input,textarea,[contenteditable]"))
      node.style.setProperty("caret-color", "transparent", "important");
    function stop() {
      for (const animation of root.getAnimations()) {
        if (!animation.effect || !animation.playbackRate) continue;
        try {
          if (Number.isFinite(animation.effect.getComputedTiming().endTime)) animation.finish();
          else animation.cancel();
        } catch {}
      }
    }
    stop();
    root.addEventListener("animationstart", stop);
    root.addEventListener("transitionrun", stop);
  }
  await document.fonts.ready;
}

async function evaluate(send, fn, contextId) {
  const { result, exceptionDetails } = await send("Runtime.evaluate", {
    expression: "(" + fn.toString() + ")()", contextId, returnByValue: true, awaitPromise: true,
  });
  if (exceptionDetails) throw new Error(exceptionDetails.exception?.description ?? exceptionDetails.text);
  return result.value;
}

async function capture(browser, width) {
  const { browserContextId } = await browser.send("Target.createBrowserContext", { disposeOnDetach: true });
  const errors = [];
  const record = text => { if (errors.length < 10) errors.push(String(text).slice(0, 240)); };
  const sessions = new Map();
  const pages = new Map();
  const ready = Promise.withResolvers();
  const loaded = new Set();
  const received = new Map();
  const changed = Promise.withResolvers();
  let mainId, loader, closing = false;

  async function attach({ sessionId, targetInfo: { type, targetId, browserContextId: context } }) {
    if (context && context !== browserContextId) throw new Error("Unexpected browser context");
    const send = (method, params) => browser.send(method, params, sessionId);
    if (!["page", "iframe", "worker", "shared_worker"].includes(type))
      throw new Error("Unexpected target " + type);
    const session = { send, worlds: new Map(), targetId };
    sessions.set(sessionId, session);
    const tasks = [
      send("Target.setAutoAttach", autoAttach),
      send("Runtime.enable"),
      send("Network.enable"),
      send("Network.setCacheDisabled", { cacheDisabled: true }),
      send("Fetch.enable", { patterns: [{ urlPattern: "*", requestStage: "Request" }] }),
    ];
    if (type === "page" || type === "iframe") {
      tasks.push(send("Page.enable"), send("Log.enable"),
        send("Page.setLifecycleEventsEnabled", { enabled: true }),
        send("Network.setBypassServiceWorker", { bypass: true }),
        send("Page.addScriptToEvaluateOnNewDocument", {
          source: "if(self.ServiceWorkerContainer)ServiceWorkerContainer.prototype.register=async()=>{console.warn('Service workers are disabled in offline previews')}",
        }),
        send("Page.addScriptToEvaluateOnNewDocument", { source: "", worldName: "preview-utility" }),
        send("Emulation.setEmulatedMedia", { media: "", features: [
          { name: "prefers-reduced-motion", value: "reduce" },
          { name: "prefers-color-scheme", value: "light" },
        ] }));
      if (type === "page") tasks.push(
        send("Emulation.setFocusEmulationEnabled", { enabled: true }),
        send("Emulation.setDeviceMetricsOverride", {
          width, height: 800, screenWidth: width, screenHeight: 800, deviceScaleFactor: 1, mobile: false,
          screenOrientation: { angle: 0, type: "landscapePrimary" },
        }));
    }
    await Promise.all(tasks);
    await send("Runtime.runIfWaitingForDebugger");
    if (type === "page") {
      pages.set(targetId, send);
      if (targetId === mainId) ready.resolve(send);
    }
  }

  browser.event = async ({ method, params: p, sessionId }) => {
    if (closing) return;
    if (method === "Target.attachedToTarget") return attach(p);
    if (method === "Target.detachedFromTarget") return sessions.delete(p.sessionId);
    const session = sessions.get(sessionId);
    if (!session) return;
    const { send, worlds, targetId } = session;
    if (method === "Fetch.requestPaused") return route(send, p, record);
    if (method === "Page.javascriptDialogOpening")
      return send("Page.handleJavaScriptDialog", { accept: p.type === "beforeunload" });
    if (method === "Runtime.consoleAPICalled" && p.type === "error")
      record(p.args.map(a => "value" in a ? String(a.value) : a.unserializableValue ?? a.description ?? a.type).join(" "));
    if (method === "Log.entryAdded" && p.entry.level === "error" && p.entry.source !== "worker") record(p.entry.text);
    if (method === "Runtime.exceptionThrown") {
      const d = p.exceptionDetails;
      record((d.exception?.description ?? d.exception?.value ?? d.text).toString().split("\n    at ")[0].replace(/^\w*Error: /, ""));
    }
    if (method === "Runtime.executionContextCreated" && p.context.name === "preview-utility") worlds.set(p.context.id, p.context.auxData?.frameId);
    if (method === "Runtime.executionContextDestroyed") worlds.delete(p.executionContextId);
    if (method === "Runtime.executionContextsCleared") worlds.clear();
    if (targetId === mainId) {
      if (method === "Network.responseReceived" && p.type === "Document" && p.frameId === mainId)
        received.set(p.loaderId, p.response);
      if (method === "Page.lifecycleEvent" && p.name === "load" && p.frameId === mainId) {
        loaded.add(p.loaderId);
        if (loader === p.loaderId) changed.resolve();
      }
    }
  };

  try {
    await browser.send("Browser.setDownloadBehavior", { behavior: "deny", browserContextId });
    mainId = (await browser.send("Target.createTarget", { url: "about:blank", browserContextId })).targetId;
    const send = pages.get(mainId) ?? await deadline(ready.promise, 8000, "Page startup timed out");
    await deadline((async () => {
      const nav = await send("Page.navigate", { url: origin + path });
      if (nav.errorText || !nav.loaderId) throw new Error("Navigation failed: " + nav.errorText);
      loader = nav.loaderId;
      if (!loaded.has(loader)) await changed.promise;
      const response = received.get(loader);
      const { frameTree } = await send("Page.getFrameTree");
      if (!response || response.status < 200 || response.status >= 300 || new URL(frameTree.frame.url).origin !== origin)
        throw new Error("Could not load static page at width " + width);
    })(), pageTimeoutMs, "Navigation timed out at width " + width);
    // Read the DOM from a separate world so page scripts cannot replace
    // querySelectorAll, getComputedStyle or the dimension getters.
    const main = [...sessions.values()].find(s => s.targetId === mainId);
    const contextId = [...main.worlds].find(([, frame]) => frame === mainId)?.[0];
    if (!contextId) throw new Error("Missing layout inspection context");
    const diagnostics = await deadline(evaluate(send, layout, contextId), pageTimeoutMs,
      "Layout timed out at width " + width);
    const png = await deadline((async () => {
      const targets = [...sessions.values()].flatMap(s => [...s.worlds.keys()].map(id => evaluate(s.send, prepare, id)));
      if (!targets.length) throw new Error("No screenshot utility world");
      await Promise.all(targets);
      const shot = await send("Page.captureScreenshot", { format: "png", captureBeyondViewport: false });
      return Buffer.from(shot.data, "base64");
    })(), pageTimeoutMs, "Screenshot timed out at width " + width);
    const image = output + "/" + width + ".png";
    if (png.length > 4 << 20) throw new Error("Screenshot exceeded 4 MiB");
    // Keep each base64 workspace RPC below the supervisor's frame limit.
    const chunk = 128 * 1024;
    for (let offset = 0; offset < png.length; offset += chunk) {
      await writeFile(image, png.subarray(offset, offset + chunk), { flag: offset ? "a" : "wx" });
    }
    const sha256 = createHash("sha256").update(png).digest("hex");
    return { width, ...diagnostics, errors, image, sha256 };
  } finally {
    closing = true;
    browser.event = () => {};
    await browser.send("Target.disposeBrowserContext", { browserContextId });
  }
}

async function main() {
  if (![".", "dist", "out", "build", "public"].includes(directory) ||
      !/^\/(?!\/)[a-zA-Z0-9._~%/?#=&-]{0,179}$/.test(path) ||
      !/^[a-zA-Z0-9_-]{1,64}$/.test(run_id) || !/^[a-f0-9]{64}$/.test(head))
    throw new Error("Invalid preview arguments");
  await mkdir(output);
  let browser;
  try {
    browser = await launch();
  } catch (error) {
    process.exitCode = 78;
    throw new Error("Unsupported Chromium launch: " + error.message);
  }
  try {
    const pages = [];
    for (const width of widths) {
      const page = await capture(browser, width);
      pages.push(page);
      console.log(width, "overflow", page.overflow, "clipped", page.clipped.length, "errors", page.errors.length);
    }
    const report = JSON.stringify({ run_id, head, pages });
    if (Buffer.byteLength(report) > 65536) throw new Error("Preview report exceeded 64 KiB");
    await writeFile(output + "/report.json", report, { flag: "wx" });
    if (pages.some((p) => p.overflow || p.errors.length || p.clipped.length)) process.exitCode = 1;
  } finally {
    await browser.close();
  }
}

main().catch((error) => {
  console.error(error.message.slice(0, 1024));
  process.exitCode ||= 1;
});
