# Use Regional Objects with an external agent

An agent keeps its own model, credentials and conversation. It submits ordered tools to a named Regional Object over HTTP or stdio MCP. The worker runs shell commands in a fresh offline Unkernel Linux guest, and the object's SQLite workspace persists between calls. The MCP bridge works with Claude Code and other clients that support stdio MCP. An HTTP client can use the same contract directly.

## Try it locally

From the repository root, install Node 24.6 or later, Rust and Python 3, then run:

```sh
npm ci --ignore-scripts --prefix guest-shell
npm ci --ignore-scripts --prefix integrations/mcp
python3 -B ops/demo/external_agent.py
```

The bundled external client writes `names.txt`, sorts it in Linux, reads the result through MCP, and checks it again after a server restart. The command uses a disposable database and needs no model account. To also run a signed-in Claude Code client against the MCP bridge, add `--claude`. That option uses the configured Claude account and requests Opus 5.5 High with a $1 CLI budget.

To check the bridge on its own after installing its dependencies, run `node --test integrations/mcp/workspace.test.mjs` from the repository root. The fixture starts the stdio bridge, captures its outgoing batch on loopback and checks that invalid tool arguments fail before any HTTP submission.

## Connect to a persistent workspace

Start the HTTP server and worker with the **same absolute** `REGIONAL_DB` path. The following single-shell example binds the service to loopback and provisions access to one object. Set `REGIONAL_TOKEN` in the shell that starts your agent client.

```sh
umask 077
export REGIONAL_DB="$PWD/authority.sqlite"
export REGIONAL_TOKEN="$(openssl rand -hex 32)"
export REGIONAL_OBJECT=session
export REGIONAL_URL=http://127.0.0.1:8080
export REGIONAL_BIND=127.0.0.1:8080
export REGIONAL_CREDENTIALS="$(printf '[{"tenant":"demo","token":"%s","external_tools":true}]' "$REGIONAL_TOKEN")"
export REGIONAL_OBJECT_GRANTS='[{"tenant":"demo","objects":[{"kind":"agent","name":"session"}]}]'
export REGIONAL_GUEST_CONFIG="$PWD/guest-config.json"
node -e 'console.log(JSON.stringify({node:process.execPath,package_dir:require("node:path").resolve("guest-shell"),tenants:["demo"]}))' > "$REGIONAL_GUEST_CONFIG"
cargo build --locked -p regional-server -p regional-worker
target/debug/regional-server &
server_pid=$!
REGIONAL_MODEL=external target/debug/regional-worker &
worker_pid=$!
```

Use `kill "$worker_pid" "$server_pid"` to stop this deployment. A remote deployment needs HTTPS at the service boundary. `REGIONAL_MODEL=external` serves tools without making model calls. The same guest executor can serve the built-in model loop in scripted or HTTP model mode. Each tenant can have one configured `exec` backend. Choose Unkernel for durable workspace edits or Daytona for the existing remote command contract.

### MCP client configuration

Point a stdio server entry at the absolute bridge path. Supply `REGIONAL_TOKEN` from the client's environment or secret store. This example uses Claude Code's environment-variable substitution.

```json
{
  "mcpServers": {
    "regional": {
      "command": "node",
      "args": ["/absolute/path/to/regional-objects/integrations/mcp/server.mjs"],
      "env": {
        "REGIONAL_URL": "http://127.0.0.1:8080",
        "REGIONAL_OBJECT": "session",
        "REGIONAL_TOKEN": "${REGIONAL_TOKEN}"
      }
    }
  }
}
```

`regional_run` queues a batch. `regional_status` reads `GET /v1/agent/{name}/runs/{run_id}` and returns the run status and ordered call results. When a human decision can be accepted, the response includes `pending_approval` with the exact `prompt` and `call_id`. This field appears after earlier tools complete and disappears after decision or cancellation. An archived run returns its final status with `archived: true` and an empty call list. A client can reconnect with the same object and run ID. To stop a run, call `regional_cancel` with e.g. `{"run_id":"sort1","event_id":"cancel-sort1"}`. Choose an event ID unused on this object and reuse it for retries. Pending and awaiting calls become cancelled. A started external call becomes unknown and can require operator reconciliation. A completed run retains its final status. To confine a Claude Code run to this workspace, launch it with the bridge as its only MCP server and disable built-in tools, as in the live demo. Other tools enabled in the client keep their own permissions.

If the connection drops after submission, call `regional_receipt` with the original event ID, for example `{"event_id":"sort1"}`. For a cancellation, use its separate event ID. This read returns the stored receipt for that event on the configured object. Use `regional_status` for subsequent execution results. A 404 means the server has no retained receipt for that ID. The original request may still be in flight or its receipt may have expired.

### Direct HTTP

```sh
curl --fail-with-body "$REGIONAL_URL/v1/agent/$REGIONAL_OBJECT/events" \
  -H "Authorization: Bearer $REGIONAL_TOKEN" -H 'Content-Type: application/json' \
  -d '{"event_id":"sort1","command":{"op":"run_tools","run_id":"sort1","tools":[{"op":"write_file","path":"names.txt","content":"pear\napple\n"},{"op":"exec","command":"sort names.txt > sorted.txt"},{"op":"read_file","path":"sorted.txt"}]}}'
curl --fail-with-body -H "Authorization: Bearer $REGIONAL_TOKEN" \
  "$REGIONAL_URL/v1/agent/$REGIONAL_OBJECT"
```

The POST acknowledges admission. Inspect the named run and its calls to get the exit code, text, or file contents. Replay the original event ID and identical command after a lost reply. Tool batches allow one to eight entries, including `list_files`, `read_file`, `write_file`, `edit_file`, `delete_file`, `exec` and a final `request_approval`. An approval parks the run for an authenticated decision. An external run ends after its batch. The next batch uses a new run ID and sees the same files. Human approval decisions use the HTTP API. Choose per-agent object grants and grant `external_tools` only to credentials allowed to submit tool batches.

### List and edit workspace files

Pass this batch to `regional_run` to list the files in the object, then replace one literal in an existing file.

```json
{"run_id":"revise-note","tools":[{"op":"list_files"},{"op":"edit_file","path":"docs/note.txt","old_text":"Status: draft","new_text":"Status: ready"}]}
```

`regional_status` returns the list result as `{"ok":true,"paths":["docs/note.txt"]}` for a workspace containing just that file. Paths include directories and appear in sorted order. An edit requires a nonempty `old_text` that occurs exactly once. An empty `new_text` deletes the match. Each text and the resulting file are limited to 4096 UTF-8 bytes. A successful edit returns `{"ok":true}`. Read the file in a subsequent call to get its updated contents.

## Commit and recovery

Each shell receives a private copy of the workspace. Its completion carries a digest of that input and only the changed or deleted files. The agent checks the current digest and call status, then publishes the file changes, tool result and continuation in one turn. A worker crash before publication leaves the old files intact. The first interrupted offline attempt can run again from those inputs after a 35-second alarm. A different image leaves the retry pending. Restore a matching [worker](../../crates/worker/README.md#shared-queue-routing) or use `regional_cancel` to stop the batch. A second expiry or an accepted grant revocation stops the batch. Check the same run ID while recovery proceeds. After publication a fresh worker recovers the files and original receipt together. Late completions after cancellation cannot update files. A shell that exits nonzero can still commit valid edits it made before exit. A runner failure, invalid final tree or oversized atomic patch leaves the old files intact.

The current workspace supports 64 UTF-8 files of up to 4 KiB each. The default serialized command limit is 64 KiB, including the patch. Shell output is bounded to 4 KiB. The guest supplies BusyBox, a private in-memory workspace, a 20-second command timeout, and no external network or host command forwarding. Empty directories and executable bits do not persist. One object admits one active run at a time, retains up to 32 detailed runs, and can keep up to 4,096 archived terminal run IDs. Larger repositories, binary artifacts, installing packages, and production multi-tenant isolation need separate work. See the [guest runner](../../guest-shell/README.md), [worker](../../crates/worker/README.md) and [agent limits](../../crates/agent/README.md).

## Running a CLI binary inside Linux

The optional [Claude Code guest qualification](../../qualification/guest-cli/README.md) runs a pinned Linux Claude Code CLI under a non-root guest user. It exercises the CLI's Read and Write tools against a synthetic Messages endpoint with a single in-memory route. This experiment has a separate guest image and memory budget. The live Claude Code demo above uses the host CLI and the production shell protocol.

## GitHub from an external agent

Grant the named object a repository in the [worker configuration](../../crates/worker/README.md#native-github-tools). With `REGIONAL_MODEL=external` the client can submit the following arguments to `regional_run` and poll `regional_status` for the same run ID. GitHub credentials stay on the worker. This batch creates a real branch, commit and pull request when connected to GitHub.

```json
{"run_id":"docs-change-1","tools":[{"op":"github_create_branch"},{"op":"github_write_file","path":"docs/agent-note.md","content":"Updated by the agent.\n","message":"Add agent note"},{"op":"github_open_pr","title":"Add agent note","body":"A small documentation update."}]}
```

`github_read_file` and `github_checks` provide base-branch file reads and commit check summaries. These actions work independently of the optional shell.
