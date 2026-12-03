# Local approval and agent smoke test

From the repository root on macOS or Linux, run:

```sh
python3 ops/demo/smoke.py
```

The command requires Python 3, Cargo, Rust, and the normal Rust build tools.
Cargo may fetch dependencies on the first build. The running demo uses loopback
HTTP, SQLite, a scripted model, and the agent's built-in workspace file tools.
It requires no provider credentials, external API, or shell guest.

The script builds both binaries and gives them a private temporary directory.
It generates separate random bearer credentials for two tenants and keeps them
out of command arguments and output. All databases, fixture files and build
artifacts in the temporary directory are removed when the script exits.

The script checks that:

- An authenticated client submits and approves a request, then reads its receipt.
- The worker completes a scripted agent run with a file write, a file read and
  a final text response. The file and read result appear in the durable state.
- An unauthenticated receipt request gets HTTP 401. The other tenant gets HTTP
  404 for the same object and receipt paths.
- An external client writes, lists, edits and reads its durable workspace using four host calls. After a restart it replays the original request and recovers the same receipt and ordered results.
- After SIGKILL and restart, the client reads the same state and receipts from
  the original authority.
- An online snapshot taken while the processes are up can be restored to a
  fresh authority using `ops/local_snapshot.py` and served independently.

The kill occurs after the file run completes and while a second agent is parked for human approval. That agent recovers the original approval call ID, accepts a decision through authenticated HTTP, and finishes with one further scripted model call. Replaying the decision returns its original receipt. Restoring the earlier backup reproduces the parked state.
