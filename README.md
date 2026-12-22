# Regional Objects

**Your agent's server died mid-command. Did the command run?**

Regional Objects is a self-hosted Rust runtime that can answer that. Each agent is a named object with its own SQLite database. Its shell commands run in throwaway Linux sandboxes. If the server or worker dies, the command is retried from the same files and **only one result is saved**.

> [!NOTE]
> This is early software. Try it, break it and tell me what happened. Read [what is tested and what isn't](docs/status.md) before you depend on it.

![A command survives its server and worker being killed. It runs twice and one result is saved.](docs/media/crash-demo.gif)

## Watch it survive a crash

You need stable Rust, Python 3 and Node 24.6 or later on macOS or Linux. No cloud account or model key.

```sh
git clone https://github.com/samar-58/regional-objects
cd regional-objects
npm ci --ignore-scripts --prefix guest-shell
python3 ops/demo/crash.py
```

The first build takes a few minutes. The demo then takes under a minute, most of it waiting for a real 35-second lease to expire.

The command finishes in its sandbox, then both processes are killed before the result is saved. New processes retry it. The file ends up with one line, even after the dead attempt's result arrives late and the client repeats its request.

## How it works

```mermaid
flowchart LR
  A[Agent or app] -- "command + event ID" --> S[Server]
  S -- "saved first" --> D[(SQLite per object)]
  S -- receipt --> A
  W[Worker] -- claims work --> S
  W -- runs in --> G[Throwaway sandbox]
  W -- "result + attempt number" --> S
```

1. **Save, then reply.** The server stores a request before it answers. Sending the same event ID again returns the original receipt.
2. **Run on a private copy.** A sandbox gets a copy of the agent's files. Nothing it changes is visible yet.
3. **Accept one winner.** Files and the command's result are saved together, only if that attempt still holds the claim. A late result from a dead attempt is refused.

Between commands an agent is just rows on disk. It can wait days for an approval with no sandbox running.

This covers offline commands. A call to an outside service can't be safely repeated by any runtime alone, so one with an unclear outcome is marked **unknown** for you to resolve.

## Sleeping agents cost almost nothing

An agent that is waiting has no process and no sandbox. We put 10,000 on an 8 GB laptop, restarted everything and woke 100 at random.

| 10,000 sleeping agents on an Apple M2 | |
| --- | ---: |
| Server and worker memory | 22 MiB |
| Sandboxes running | 0 |
| Wake one, run a command, save the result | 372 ms median, 381 ms p95 |

These are small agents, woken one at a time with no model calls. A run with 100,000 used the same memory, with slower and less even wakes. [Method, limits and raw results](qualification/fleet/README.md)

## What you can do with it

- **Give Claude Code or another MCP client a durable shell.** [Connect an agent](integrations/mcp/README.md)
- **Run jobs from TypeScript.** Submit a command, disconnect, and pick it up later by ID. [SDK](sdk/typescript/README.md) · [Jobs API](docs/jobs.md)
- **Write your own durable object in Rust.** Handle commands in a transaction and set alarms. [Scheduled job example](examples/scheduled-job/README.md)
- **Pause for a human.** An agent can wait for an approval across restarts. [Agent contract](crates/agent/README.md)
- **Host it yourself.** Use [one Linux machine](ops/single-host.md) or [Railway](ops/railway/README.md).

State can live in local SQLite, in [S3-compatible storage](crates/regional-store/README.md), or in a [replicated log](crates/log/README.md) that commits on a majority of replicas.

## Learn more

- [Platform guide](docs/platform.md) and [architecture](docs/architecture.md)
- [Runtime](crates/runtime/README.md), [HTTP server](crates/server/README.md) and [worker](crates/worker/README.md)
- [Backup and restore](ops/README.md)
- [How it compares](docs/research.md) with Cloudflare Durable Objects, Rivet, Restate and celld
- [Benchmarks and test evidence](qualification/README.md)
- An [illustrated guide](docs/field-guide.html) to the codebase. Open it in a browser from your clone.

## Contributing

Bug reports and failure stories are especially useful. See [Contributing](CONTRIBUTING.md), and [report security issues privately](SECURITY.md).

```sh
cargo test --workspace --all-features --locked
```

[MIT License](LICENSE). Read the [third-party terms](THIRD_PARTY.md) before distributing guest binaries or images.
