// Guest-only entrypoint. The profile image supplies Node, Playwright and Chromium.
// Fulfil requests directly from the pinned fork without starting a web server.
import { createHash } from "node:crypto";
import { lstat, mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";

const [directory, path, run_id, head] = process.argv.slice(2);
const origin = "https://preview.invalid";
const output = ".regional-preview";
const widths = [375, 768, 1280];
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

function layout() {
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

async function capture(browser, width) {
  const context = await browser.newContext({
    viewport: { width, height: 800 }, deviceScaleFactor: 1,
    serviceWorkers: "block", acceptDownloads: false, reducedMotion: "reduce",
  });
  try {
    const errors = [];
    const record = (text) => {
      if (errors.length < 10) errors.push(text.slice(0, 240));
    };
    await context.route("**/*", async (route) => {
      const request = route.request();
      const url = new URL(request.url());
      if (url.origin !== origin || request.method() !== "GET") {
        record("Blocked offline request " + url.origin);
        return route.abort();
      }
      try {
        await route.fulfill({ path: await asset(url) });
      } catch {
        record("Missing static asset " + url.pathname);
        await route.fulfill({ status: 404, body: "Not found" });
      }
    });
    const page = await context.newPage();
    page.setDefaultTimeout(3500);
    page.on("console", (message) => {
      if (message.type() === "error") record(message.text());
    });
    page.on("pageerror", (error) => record(error.message));
    const response = await page.goto(origin + path);
    if (!response?.ok() || new URL(page.url()).origin !== origin)
      throw new Error("Could not load static page at width " + width);
    await page.evaluate(() => document.fonts.ready.then(() => undefined));
    const diagnostics = await page.evaluate(layout);
    const png = await page.screenshot({ animations: "disabled", type: "png" });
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
    await context.close();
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
    const { chromium } = await import("playwright-core");
    browser = await chromium.launch({
      executablePath: "/opt/tool/bin/chromium", headless: true, timeout: 8000,
      args: [
        "--disable-gpu", "--disable-gpu-compositing", "--disable-software-rasterizer",
        "--disable-dev-shm-usage", "--disable-webgl", "--use-gl=disabled",
      ],
    });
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
