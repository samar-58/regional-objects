// End-to-end: each case starts the real bin/guest-shell in a new process and boots a guest.
import { test } from "node:test";
import assert from "node:assert/strict";
import { LIMITS } from "../src/protocol.mjs";
import { invoke } from "./helpers.mjs";

test("the interpreter accepts the usual limits and returns workspace edits", async () => {
  const result = await invoke(
    { command: "sort input > output && cat output", files: { input: "b\na\n" } },
    { args: ["--memory-mib=64", "--no-jit", "--timeout-ms=10000"] },
  );
  assert.equal(result.code, 0, result.stderr);
  assert.deepEqual(result.result, {
    text: "a\nb\n",
    exit_code: 0,
    files: { input: "b\na\n", output: "a\nb\n" },
  });
});

test("sorts a workspace file in the guest and returns the complete final file map", async () => {
  const r = await invoke({
    command: "sort -u names.txt > out/sorted.txt && rm stale.txt && cat out/sorted.txt && echo note >&2",
    files: { "names.txt": "pear\napple\nfig\napple\n", "stale.txt": "old\n", "out/keep.md": "kept\n" },
  });
  assert.equal(r.code, 0, r.stderr);
  assert.match(r.stdout, /^\{.*\}\n$/s);
  assert.equal(r.stdout.split("\n").length, 2, "exactly one JSON line");
  assert.deepEqual(r.result, {
    text: "apple\nfig\npear\nnote\n",
    exit_code: 0,
    files: {
      "names.txt": "pear\napple\nfig\napple\n",
      "out/keep.md": "kept\n",
      "out/sorted.txt": "apple\nfig\npear\n",
    },
  });
  assert.deepEqual(Object.keys(r.result.files), [...Object.keys(r.result.files)].sort());
});

test("a failing command is a result, not a runner failure", async () => {
  const r = await invoke({ command: "echo out; ls missing; mkdir -p empty/dir; printf '\\357\\273\\277bom' > b.txt; exit 7", files: {} });
  assert.equal(r.code, 0, r.stderr);
  assert.equal(r.result.exit_code, 7);
  assert.match(r.result.text, /^out\nls: missing: No such file or directory\n$/);
  assert.deepEqual(r.result.files, { "b.txt": "﻿bom" }, "empty dirs dropped, BOM kept");
});

test("output text is truncated to 4096 bytes", async () => {
  const r = await invoke({ command: "i=0; while [ $i -lt 3000 ]; do printf 'é'; i=$((i+1)); done", files: {} });
  assert.equal(r.code, 0, r.stderr);
  assert.equal(r.result.text, "é".repeat(2048));
});

test("BusyBox drops guest privileges before evaluating caller text", async () => {
  const r = await invoke({
    command: `id -u; id -g; test ! -w /etc/passwd && echo protected; grep NoNewPrivs /proc/self/status; printf '%s' "a 'quote' and $HOME" > result`,
    files: {},
  });
  assert.equal(r.code, 0, r.stderr);
  assert.equal(r.result.exit_code, 0, r.result.text);
  assert.match(r.result.text, /^1000\n1000\nprotected\nNoNewPrivs:\s+1\n$/);
  assert.equal(r.result.files.result, "a 'quote' and /tmp");
});

test("the guest is offline and sees no host environment, commands or files", async () => {
  const r = await invoke(
    {
      command: [
        "env | sort",
        "echo ---",
        "ls /sys/class/net",
        "wget -q -T 2 -O- http://1.1.1.1 >/dev/null 2>&1 && echo NET-OPEN || echo net-closed",
        "ls /run/kw/bin >/dev/null 2>&1 && echo HOSTCMDS || echo no-host-commands",
        "ls /Users /home/samarsayed >/dev/null 2>&1 && echo HOSTFS || echo no-host-fs",
        "grep -c ' /work ' /proc/mounts",
      ].join("; "),
      files: {},
    },
    { env: { PATH: process.env.PATH, RO_SECRET_TOKEN: "hunter2", ANTHROPIC_API_KEY: "sk-test" } },
  );
  assert.equal(r.code, 0, r.stderr);
  const text = r.result.text;
  assert.doesNotMatch(text, /hunter2|sk-test|RO_SECRET|ANTHROPIC/);
  assert.match(text, /PATH=\/usr\/local\/bin:\/usr\/bin:\/bin:\/usr\/sbin:\/sbin\n/);
  assert.match(text, /---\nlo\n/, "loopback only");
  assert.match(text, /net-closed\nno-host-commands\nno-host-fs\n1\n$/);
});

test("request rejections exit 2 before any guest runs", async () => {
  const cases = [
    [{ command: "ls", files: { "../escape": "x" } }, "path"],
    [{ command: "ls", files: { "/etc/passwd": "x" } }, "path"],
    [{ command: "ls", files: { a: "x".repeat(4097) } }, "file_limit"],
    [{ command: "ls", files: Object.fromEntries(Array.from({ length: 65 }, (_, i) => [`f${i}`, ""])) }, "file_limit"],
    [{ command: "ls", files: {}, cwd: "/" }, "invalid_request"],
    [JSON.stringify({ command: "ls", files: {} }) + " ".repeat(LIMITS.maxRequestBytes), "invalid_request"],
    [Buffer.from([0xff, 0xfe]), "encoding"],
  ];
  for (const [input, code] of cases) {
    const t0 = performance.now();
    const r = await invoke(input);
    assert.equal(r.code, 2, `${code}: ${r.stderr}`);
    assert.equal(r.stdout, "");
    assert.equal(r.error?.error, code, r.stderr);
    assert.ok(performance.now() - t0 < 5000);
  }
  const r = await invoke({ command: "ls", files: {} }, { args: ["--net=on"] });
  assert.equal(r.code, 2, r.stderr);
  assert.equal(r.error?.error, "invalid_request", r.stderr);
});

const runFailures = [
  ["an output file over 4096 bytes", "head -c 4097 /dev/zero | tr '\\0' a > big.txt", "file_limit"],
  ["more than 64 output files", "i=0; while [ $i -lt 65 ]; do echo > f$i; i=$((i+1)); done", "file_limit"],
  ["a symlink", "echo x > a; ln -s a b", "unsupported_entry"],
  ["a symlink escaping /work", "ln -s /etc/passwd p", "unsupported_entry"],
  ["non-UTF-8 file content", "printf '\\377' > bin.dat", "encoding"],
  ["a file name outside the grammar", "echo x > 'a b.txt'", "path"],
  ["unbounded output", "yes", "output_limit"],
];
for (const [name, command, code] of runFailures) {
  test(`fails closed on ${name}`, async () => {
    const r = await invoke({ command, files: { "in.txt": "keep\n" } });
    assert.equal(r.code, 3, r.stderr);
    assert.equal(r.stdout, "");
    assert.equal(r.error?.error, code);
  });
}

test("fails closed on timeout", async () => {
  const t0 = performance.now();
  const r = await invoke({ command: "sleep 30", files: {} }, { args: ["--timeout-ms=1500"] });
  assert.equal(r.code, 3);
  assert.equal(r.stdout, "");
  assert.equal(r.error?.error, "timeout");
  assert.ok(performance.now() - t0 < 10_000);
});

test("in-run caps bound /work but temporary files may exceed final limits", async () => {
  const r = await invoke({
    command: [
      "head -c 100000 /dev/zero > big; echo big=$?; wc -c < big; rm big",
      "i=0; while [ $i -lt 300 ]; do true > t$i || break; i=$((i+1)); done 2>/dev/null; echo made=$i; rm -f t*",
      "echo done > ok.txt",
    ].join("; "),
    files: {},
  });
  assert.equal(r.code, 0, r.stderr);
  assert.match(r.result.text, /big=1\n\s*6\d{4}\n/, "a file stops near 64 KiB");
  assert.match(r.result.text, /made=256\n/, "at most 256 entries under /work");
  assert.deepEqual(r.result.files, { "ok.txt": "done\n" });
});

test("a file named __proto__ survives the guest round trip", async () => {
  const result = await invoke({command:"cat __proto__", files:{["__proto__"]:"kept"}});
  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.result.files["__proto__"], "kept");
});

test("a full workspace survives a response larger than the stdout pipe buffer", async () => {
  const files = Object.fromEntries(Array.from({ length: 64 }, (_, i) => [`f${i}`, "\u0000".repeat(4096)]));
  const r = await invoke({command:"true",files});
  assert.equal(r.code, 0, r.stderr);
  assert.deepEqual(r.result.files, files);
});
