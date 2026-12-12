// Request/result protocol for the guest shell runner. Pure functions: no guest, no I/O.
//
// Request (stdin):  {"command": string, "files": {path: text}}
// Result  (stdout): {"text": string, "exit_code": 0..255, "files": {path: text}}
//
// Paths follow the regional-agent workspace grammar (crates/agent/src/lib.rs): at most
// 240 bytes, slash-separated segments of 1 to 64 ASCII letters, digits, dots, underscores
// or hyphens, never "." or "..". As in crates/sandbox/src/workspace.rs, a key may not
// also be the directory of another key ("a" and "a/b" together are rejected).

export const LIMITS = Object.freeze({
  maxFiles: 64,
  maxFileBytes: 4096,
  maxCommandBytes: 4096,
  maxTextBytes: 4096,
  maxPathBytes: 240,
  maxSegmentBytes: 64,
  // Raw request bytes: 64 files of 4096 bytes, worst-case JSON escaping (\u0000 is 6x)
  // plus paths and the command.
  maxRequestBytes: 2 * 1024 * 1024,
});

/** A rejection the caller reports as a structured error. `kind` picks the process exit code. */
export class RunnerError extends Error {
  /**
   * @param {"invalid_request"|"encoding"|"path"|"file_limit"|"unsupported_entry"|"output_limit"|"timeout"|"guest_failure"} code
   * @param {string} message
   * @param {"request"|"run"} kind
   */
  constructor(code, message, kind = "request") {
    super(message);
    this.code = code;
    this.kind = kind;
  }
}

const SEGMENT = /^[A-Za-z0-9._-]{1,64}$/;

/** The regional-agent logical key grammar. */
export function validPath(path) {
  if (typeof path !== "string" || path.length === 0) return false;
  // ASCII-only grammar, so string length equals byte length once segments match.
  if (path.length > LIMITS.maxPathBytes) return false;
  return path.split("/").every((s) => SEGMENT.test(s) && s !== "." && s !== "..");
}

const encoder = new TextEncoder();

export function utf8Bytes(s) {
  return encoder.encode(s).length;
}

/**
 * Validate a complete file map: grammar, count, per-file bytes, well-formed text, and no
 * key that is also a directory of another key. `side` names the map in messages.
 * @returns {Map<string,string>} sorted by key
 */
export function validateFiles(files, side) {
  if (files === null || typeof files !== "object" || Array.isArray(files)) {
    throw new RunnerError("invalid_request", `${side} files must be an object of path to text`);
  }
  const entries = Object.entries(files);
  if (entries.length > LIMITS.maxFiles) {
    throw new RunnerError("file_limit", `${side} has ${entries.length} files; the limit is ${LIMITS.maxFiles}`, side === "input" ? "request" : "run");
  }
  const kind = side === "input" ? "request" : "run";
  const keys = new Set();
  for (const [path, text] of entries) {
    if (!validPath(path)) throw new RunnerError("path", `${side} path ${JSON.stringify(path)} is not a valid logical file key`, kind);
    if (typeof text !== "string") throw new RunnerError("invalid_request", `${side} file ${path} must be a string`, kind);
    if (!text.isWellFormed()) throw new RunnerError("encoding", `${side} file ${path} is not valid UTF-8 text`, kind);
    if (utf8Bytes(text) > LIMITS.maxFileBytes) {
      throw new RunnerError("file_limit", `${side} file ${path} exceeds ${LIMITS.maxFileBytes} bytes`, kind);
    }
    keys.add(path);
  }
  for (const path of keys) {
    for (let i = path.indexOf("/"); i !== -1; i = path.indexOf("/", i + 1)) {
      if (keys.has(path.slice(0, i))) {
        throw new RunnerError("path", `${side} path ${path.slice(0, i)} is both a file and a directory`, kind);
      }
    }
  }
  return new Map(entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
}

/**
 * Parse and validate raw stdin bytes into {command, files}. Fails closed on anything
 * outside the contract: unknown keys, wrong types, invalid UTF-8, limits, path grammar.
 */
export function parseRequest(bytes) {
  if (bytes.length > LIMITS.maxRequestBytes) {
    throw new RunnerError("invalid_request", `request exceeds ${LIMITS.maxRequestBytes} bytes`);
  }
  let text;
  try {
    text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
  } catch {
    throw new RunnerError("encoding", "request is not valid UTF-8");
  }
  let req;
  try {
    req = JSON.parse(text);
  } catch {
    throw new RunnerError("invalid_request", "request is not one JSON value");
  }
  if (req === null || typeof req !== "object" || Array.isArray(req)) {
    throw new RunnerError("invalid_request", "request must be a JSON object");
  }
  const keys = Object.keys(req).sort();
  if (keys.length !== 2 || keys[0] !== "command" || keys[1] !== "files") {
    throw new RunnerError("invalid_request", 'request must have exactly the keys "command" and "files"');
  }
  const { command } = req;
  if (typeof command !== "string" || command.trim() === "") {
    throw new RunnerError("invalid_request", "command must be a non-empty string");
  }
  if (!command.isWellFormed()) throw new RunnerError("encoding", "command is not valid UTF-8 text");
  if (command.includes("\0")) throw new RunnerError("invalid_request", "command contains a NUL byte");
  if (utf8Bytes(command) > LIMITS.maxCommandBytes) {
    throw new RunnerError("invalid_request", `command exceeds ${LIMITS.maxCommandBytes} bytes`);
  }
  return { command, files: validateFiles(req.files, "input") };
}

/**
 * Decode guest output like the worker's command_result: lossy UTF-8, then cut to at most
 * `max` bytes on a character boundary.
 */
export function boundedText(bytes, max = LIMITS.maxTextBytes) {
  const text = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true }).decode(bytes);
  const buf = encoder.encode(text);
  if (buf.length <= max) return text;
  let end = max;
  while (end > 0 && (buf[end] & 0xc0) === 0x80) end--; // back off continuation bytes
  return new TextDecoder("utf-8", { ignoreBOM: true }).decode(buf.subarray(0, end));
}

/** Strict UTF-8 decode of a guest file; BOMs are kept as content. */
export function decodeFile(path, bytes) {
  try {
    return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
  } catch {
    throw new RunnerError("encoding", `output file ${path} is not valid UTF-8 text`, "run");
  }
}

/** Exact result JSON. Keys are in a fixed order; files are sorted. */
export function encodeResult({ text, exitCode, files }) {
  if (!Number.isInteger(exitCode) || exitCode < 0 || exitCode > 255) {
    throw new RunnerError("guest_failure", `exit code ${exitCode} is outside 0..255`, "run");
  }
  const out = Object.create(null);
  for (const [k, v] of files) out[k] = v;
  return JSON.stringify({ text, exit_code: exitCode, files: out });
}
