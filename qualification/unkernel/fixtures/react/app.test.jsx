import { expect, test } from "bun:test";
import { isValidElement } from "react";
import { App } from "./app.jsx";

test("React renders a link from a source mapping", () => {
  const link = App();
  expect(isValidElement(link)).toBe(true);
  expect(link.props.href).toBe("https://example.org/src/app.jsx");
});

test("the direct and transitive resolutions have distinct versions", async () => {
  const version = async (dir) =>
    (await Bun.file(dir + "/node_modules/@jridgewell/resolve-uri/package.json").json()).version;
  expect(await version(".")).toBe("3.0.0");
  expect(await version("node_modules/@jridgewell/trace-mapping")).toBe("3.1.3");
});
