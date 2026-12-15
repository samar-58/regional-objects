import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { App, TASKS, summarize, toggle, visible } from "./app.jsx";

test("task state helpers filter, count and toggle without mutation", () => {
  expect(visible(TASKS, "open").map((t) => t.id)).toEqual(["bundle", "mobile", "notes"]);
  expect(visible(TASKS, "done")).toHaveLength(3);
  expect(summarize(TASKS)).toEqual({ total: 6, done: 3, areas: { Dependencies: 0, Quality: 1, Build: 1, Release: 1 } });
  const next = toggle(TASKS, "bundle");
  expect(summarize(next).done).toBe(4);
  expect(TASKS.find((t) => t.id === "bundle").done).toBe(false);
});

test("React DOM renders every task, the summary and the source link", () => {
  const html = renderToStaticMarkup(<App />);
  expect(html.match(/data-task=/g)).toHaveLength(6);
  expect(html).toContain("<title>Release checklist - 3 of 6 done</title>");
  expect(html).toContain('href="https://example.org/src/app.jsx"');
  expect(renderToStaticMarkup(<App initialFilter="open" />).match(/data-task=/g)).toHaveLength(3);
});

test("the direct and transitive resolutions have distinct versions", async () => {
  const version = async (dir) =>
    (await Bun.file(dir + "/node_modules/@jridgewell/resolve-uri/package.json").json()).version;
  expect(await version(".")).toBe("3.0.0");
  expect(await version("node_modules/@jridgewell/trace-mapping")).toBe("3.1.3");
});

test("React and React DOM are the pinned matching release", async () => {
  const version = async (name) => (await Bun.file(`node_modules/${name}/package.json`).json()).version;
  expect(await version("react")).toBe("19.1.1");
  expect(await version("react-dom")).toBe("19.1.1");
  expect(await version("scheduler")).toBe("0.26.0");
});
