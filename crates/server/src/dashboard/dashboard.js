"use strict";

const byId = id => document.getElementById(id);
const tabs = document.querySelectorAll("nav button");
const command = byId("command");
let session;
let busy = false;
let uncertain = false;

function controls() {
  byId("open").disabled = byId("token").disabled = busy;
  byId("refresh").disabled = busy;
  byId("run").disabled = busy || uncertain || !command.value.trim();
  command.readOnly = busy;
  for (const button of [...tabs, ...document.querySelectorAll("#paths button, #past button")]) {
    button.disabled = busy || (uncertain && (button.dataset.panel === "files" || byId("paths").contains(button)));
  }
}

function select(panel) {
  for (const tab of tabs) {
    tab.setAttribute("aria-pressed", String(tab.dataset.panel === panel));
    byId(tab.dataset.panel).hidden = tab.dataset.panel !== panel;
  }
  byId("error").textContent = "";
}

function signOut(message = "") {
  session?.controller.abort();
  session = null;
  busy = uncertain = false;
  byId("workspace").hidden = byId("logout").hidden = true;
  byId("login").hidden = false;
  byId("token").value = command.value = "";
  byId("open").textContent = "Open workspace →";
  for (const id of ["generation", "paths", "count", "content", "filename", "past", "executed", "output", "exit", "status"]) {
    byId(id).replaceChildren();
  }
  byId("preview").hidden = true;
  byId("loginError").textContent = message;
  select("commands");
  controls();
}

async function request(path = "", payload) {
  const {token, controller} = session;
  const response = await fetch("/v1/agent/personal" + path, {
    method: payload ? "POST" : "GET",
    headers: {Authorization: "Bearer " + token, "Content-Type": "application/json"},
    body: JSON.stringify(payload),
    credentials: "omit", cache: "no-store", redirect: "error",
    signal: AbortSignal.any([controller.signal, AbortSignal.timeout(30000)])
  });
  controller.signal.throwIfAborted();
  if (response.status === 401 || response.status === 403) {
    signOut("Access denied. Check the token for this service.");
    throw new Error("Access denied");
  }
  if (!response.ok) throw new Error("Request failed (HTTP " + response.status + ").");
  const data = await response.json();
  controller.signal.throwIfAborted();
  return data;
}

// Serialize actions. A lost response never causes a second command submission.
async function perform(label, action) {
  if (busy || !session) return;
  const current = session;
  busy = true;
  controls();
  byId("loginError").textContent = byId("error").textContent = "";
  byId("status").textContent = label;
  if (byId("workspace").hidden) byId("open").textContent = "Connecting…";
  try {
    await action();
  } catch (error) {
    if (session !== current) return;
    const message = error instanceof TypeError || error.name === "TimeoutError"
      ? "Couldn’t reach the service." : error.message;
    if (byId("workspace").hidden) signOut(message);
    else byId("error").textContent = message + (uncertain ? " Refresh and check history before retrying." : "");
  } finally {
    if (session === current) {
      busy = false;
      byId("status").textContent = "";
      controls();
    }
    if (!session || session === current) byId("open").textContent = "Open workspace →";
  }
}

async function waitForRun(id) {
  const signal = session.controller.signal;
  const deadline = Date.now() + 90000;
  while (Date.now() < deadline) {
    const run = await request("/runs/" + encodeURIComponent(id));
    if (run.status !== "active") return run;
    await new Promise(resolve => setTimeout(resolve, 500));
    signal.throwIfAborted();
  }
  throw new Error("Still waiting for a result.");
}

function showOutput(call, source = call?.tool?.command) {
  byId("executed").textContent = source ? "$ " + source : "";
  const result = call?.result;
  byId("exit").textContent = result?.exit_code != null ? "Exit " + result.exit_code : call?.status ?? "";
  byId("output").textContent = call ? result?.text || "No output." : "Run a command to see its output.";
}

function item(text, detail, action) {
  const button = document.createElement("button");
  const title = document.createElement("code");
  const hint = document.createElement("small");
  title.textContent = text;
  hint.textContent = detail;
  button.append(title, hint);
  button.addEventListener("click", action);
  return button;
}

async function refresh(showLatest = false) {
  let state = await request();
  const active = state.runs.find(run => run.status === "active");
  if (active) {
    uncertain = true;
    byId("status").textContent = "Waiting for the current run…";
    await waitForRun(active.run_id);
    state = await request();
    if (state.runs.some(run => run.status === "active")) throw new Error("Workspace busy.");
  }
  uncertain = false;
  byId("generation").textContent = state.workspace ? "Generation " + state.workspace.generation : "Inline workspace";
  const calls = state.calls.filter(call => call.tool?.op === "exec").reverse();
  const past = byId("past");
  past.replaceChildren();
  if (!calls.length) past.textContent = "No commands yet.";
  for (const call of calls) {
    const exit = call.result?.exit_code;
    past.append(item(call.tool.command, exit == null ? call.status : "Exit " + exit, () => {
      command.value = call.tool.command;
      select("commands");
      showOutput(call);
      controls();
      command.focus();
    }));
  }
  if (showLatest) showOutput(calls[0]);
}

async function execute(tool) {
  if (uncertain) throw new Error("Check the previous run.");
  const run_id = "ui-" + crypto.randomUUID();
  uncertain = true;
  await request("/events", {event_id: run_id, command: {op: "run_tools", run_id, tools: [tool]}});
  const run = await waitForRun(run_id);
  await refresh();
  if (run.status !== "completed" || !run.calls[0]?.result) throw new Error("Run ended without a result.");
  return run.calls[0];
}

async function listFiles() {
  byId("preview").hidden = true;
  byId("paths").replaceChildren();
  byId("count").textContent = "";
  const {result} = await execute({op: "list_files"});
  if (!result.ok) throw new Error("Couldn’t list this workspace. Try ls in Commands.");
  byId("count").textContent = String(result.paths.length);
  if (!result.paths.length) byId("paths").textContent = "No files yet. Create one in Commands.";
  for (const path of result.paths) {
    byId("paths").append(item(path, "View", () => perform("Reading file…", async () => {
      byId("preview").hidden = true;
      const {result} = await execute({op: "read_file", path});
      if (!result.ok) throw new Error("Couldn’t preview this file. Open a UTF-8 text file up to 4 KiB.");
      byId("filename").textContent = path;
      byId("content").textContent = result.content || "Empty file.";
      byId("preview").hidden = false;
      byId("filename").focus();
    })));
  }
}

byId("connect").addEventListener("submit", event => {
  event.preventDefault();
  if (busy) return;
  session = {token: byId("token").value.trim(), controller: new AbortController()};
  byId("token").value = "";
  perform("Connecting…", async () => {
    await refresh(true);
    byId("login").hidden = true;
    byId("workspace").hidden = byId("logout").hidden = false;
    byId("name").focus();
  });
});

byId("shell").addEventListener("submit", event => {
  event.preventDefault();
  if (byId("run").disabled) return;
  if (new TextEncoder().encode(command.value).length > 4096) {
    byId("error").textContent = "Commands can contain up to 4 KiB.";
    return;
  }
  perform("Running command…", async () => {
    const source = command.value;
    byId("executed").textContent = byId("output").textContent = byId("exit").textContent = "";
    showOutput(await execute({op: "exec", command: source}), source);
  });
});
command.addEventListener("input", controls);
command.addEventListener("keydown", event => {
  if ((event.ctrlKey || event.metaKey) && event.key === "Enter") {
    event.preventDefault();
    byId("shell").requestSubmit();
  }
});
for (const tab of tabs) {
  tab.addEventListener("click", () => {
    select(tab.dataset.panel);
    if (tab.dataset.panel === "files") perform("Listing files…", listFiles);
  });
}
byId("refresh").addEventListener("click", () => perform("Refreshing…", async () => {
  await refresh(true);
  if (!byId("files").hidden) await listFiles();
}));
byId("logout").addEventListener("click", () => signOut());
window.addEventListener("pagehide", () => signOut());
controls();
