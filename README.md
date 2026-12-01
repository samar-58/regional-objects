# Regional Objects

A self-hostable durable object runtime under development in Rust. A named object can receive a message, commit a decision, sleep for days, and resume in its home region. The first two applications are an approval object and an agent session. Only the agent that requests shell execution needs a sandbox.

Start with the [architecture decision](docs/architecture.md). The [beta plan](docs/beta.md) defines the first implementation slice, failure drills and release criteria. The [research notes](docs/research.md) explain where existing platforms already cover the product hypothesis.

## Run the recovery tests

```sh
cargo test --locked
```

The root crate implements SQLite receipts, alarms and a local publication authority. Integration tests kill a worker process on either side of publication, recover from the last acknowledged revision, and reject a stale owner's write. Use the [local recovery instructions](ops/README.md) to back up and restore the authority. The performance figures in the beta plan are qualification targets.
