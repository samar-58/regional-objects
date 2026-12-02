// Pure protocol checks: no guest boots here.
import { test } from "node:test";
import assert from "node:assert/strict";
import { validPath, parseRequest, boundedText, encodeResult, RunnerError } from "../src/protocol.mjs";

const req = (o) => Buffer.from(JSON.stringify(o));
const rejects = (bytes, code) =>
  assert.throws(() => parseRequest(bytes), (e) => e instanceof RunnerError && e.code === code && e.kind === "request");

test("path grammar matches the regional-agent logical key rules", () => {
  for (const ok of ["a", "docs/a.md", ".gitignore", "a-b_c.d/e", "x".repeat(64), `${"a".repeat(60)}/`.repeat(3) + "b"]) {
    assert.equal(validPath(ok), true, ok);
  }
  for (const bad of ["", "/abs", "a/", "a//b", ".", "..", "a/../b", "a/./b", "../x", "x".repeat(65), "a b", "é", "a\\b", "a:b", `${"a/".repeat(120)}a`]) {
    assert.equal(validPath(bad), false, bad);
  }
});

test("request shape is exact", () => {
  rejects(Buffer.from("not json"), "invalid_request");
  rejects(Buffer.from("[]"), "invalid_request");
  rejects(req({ command: "ls" }), "invalid_request");
  rejects(req({ command: "ls", files: {}, env: {} }), "invalid_request");
  rejects(req({ command: "  ", files: {} }), "invalid_request");
  rejects(req({ command: 1, files: {} }), "invalid_request");
  rejects(req({ command: "ls", files: [] }), "invalid_request");
  rejects(req({ command: "ls", files: { a: 1 } }), "invalid_request");
  rejects(req({ command: "a\u0000b", files: {} }), "invalid_request");
  rejects(req({ command: "x".repeat(4097), files: {} }), "invalid_request");
});

test("encoding fails closed", () => {
  rejects(Buffer.from([0x7b, 0xff, 0x7d]), "encoding");
  rejects(Buffer.from('{"command":"ls","files":{"a":"\\ud800"}}'), "encoding");
  rejects(Buffer.from('{"command":"\\udfff","files":{}}'), "encoding");
});

test("file limits and traversal fail closed", () => {
  rejects(req({ command: "ls", files: { "../etc/passwd": "x" } }), "path");
  rejects(req({ command: "ls", files: { "/etc/passwd": "x" } }), "path");
  rejects(req({ command: "ls", files: { "a/./b": "x" } }), "path");
  rejects(req({ command: "ls", files: { a: "x", "a/b": "y" } }), "path");
  rejects(req({ command: "ls", files: { a: "é".repeat(2049) } }), "file_limit"); // 4098 bytes
  const many = Object.fromEntries(Array.from({ length: 65 }, (_, i) => [`f${i}`, ""]));
  rejects(req({ command: "ls", files: many }), "file_limit");
  // Exactly at the limits is fine.
  const max = Object.fromEntries(Array.from({ length: 64 }, (_, i) => [`f${i}`, "x".repeat(4096)]));
  assert.equal(parseRequest(req({ command: "ls", files: max })).files.size, 64);
});

test("__proto__ is an ordinary key end to end", () => {
  const { files } = parseRequest(Buffer.from('{"command":"ls","files":{"__proto__":"p"}}'));
  assert.equal(files.get("__proto__"), "p");
  assert.equal(encodeResult({ text: "", exitCode: 0, files }), '{"text":"","exit_code":0,"files":{"__proto__":"p"}}');
});

test("output text is cut to 4096 bytes on a character boundary", () => {
  assert.equal(boundedText(Buffer.from("é".repeat(3000))), "é".repeat(2048));
  assert.equal(Buffer.byteLength(boundedText(Buffer.from("a" + "é".repeat(3000)))), 4095);
  assert.equal(boundedText(Buffer.from([0x61, 0xff])), "a�"); // lossy, like the worker
});
