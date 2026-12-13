#!/opt/tool/bin/node
import assert from "node:assert/strict";
import { mkdirSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
assert.equal(typeof require("unkernel").createKernel, "function");
const { version } = require("unkernel/package.json");
mkdirSync("dist", { recursive: true });
writeFileSync("dist/version.txt", `unkernel ${version}\n`);
