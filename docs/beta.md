# Private beta delivery plan

These are qualification targets and experiments. No benchmark or recovery drill has run yet.

| Stage | Work | Evidence required to advance |
| --- | --- | --- |
| 1. Object contract | Cargo workspace with runtime, object-local SQLite store, SDK and conformance tests. Implement typed approval object, idempotent send, inspect and receipt lookup. | Two workers race on one object. The committed history has one revision per accepted transition. Kill workers on either side of commit, drop the reply, and recover the original receipt. |
| 2. Regional service | HTTP ingress, durable alarms, fair scheduler, process draining, bounded queues, auth and tenant-scoped storage. Install the same binaries in a local test deployment and a multi-zone beta deployment with the regional publication protocol. | Sleep 100,000 objects with no per-object task or VM. Wake by timer during a worker restart. Flood one tenant and check that another continues to make progress. |
| 3. Operations | History inspector, metrics, backup and restore, version pinning and migration, incident runbooks and resource budgets. | A second operator can install, restore and roll back from the written instructions. Old and new workers process compatible versions during a rolling deploy. |
| 4. Agent surface | Model adapter, transcript, cancellation, streaming receipts and effect reconciliation. Use a simulated executor with injected timeouts, delayed completions and lost replies. | An agent parks while awaiting approval through a deploy. A late model completion cannot revive a cancelled run. A text-only workload allocates zero sandboxes. |
| 5. External sandbox | Connect one provider behind a per-tenant capability flag. Test against a disposable tenant with capped spend. Export durable workspace manifests and clean up leaked sessions. | Kill the dispatcher after a provider accepts a command. Recover its outcome or show unknown with a supported reconciliation path. Verify quotas, isolation, credential scope and deletion. |
| 6. Partner beta | Run one non-agent workload and one intermittently tool-using agent with design partners. Publish deployment envelope, measured SLOs, costs, limits and escalation path. | Partners can locate a stuck object, determine the last confirmed effect and recover without a database edit. Meet the agreed failure and capacity targets under partner traces. |

## Qualification workload

Proposed starting envelope for a reproducible test is 100,000 named objects, 1,000 active keys, 200 admitted one-KiB commands per second, 4 KiB of state per key, and a 24-hour soak. Report hardware, regions, standby placement, retention and payload distribution. Measure same-region p99 admission and admission-to-committed-reply separately. Initial targets are below 100 ms and 250 ms respectively on bounded local handlers. Vary hot-key skew and tenant mix. Report queue age and latency histograms as the system saturates. Slow external providers have their own service-time and waiting-time distributions.

For the economics test, replay identical agent traces with 0%, 5% and 50% shell use. Compare an on-demand sandbox, a per-session VM with its normal idle policy, and an existing actor platform. Equalize retention, failure guarantees, model usage and output sizes. Record runtime CPU and RSS, database I/O and replicated WAL, artifacts, provider minimum billing, sandbox seconds, cold-start latency and operator time. Report cost per 1,000 completed runs and per million sleeping object-hours separately. A lower VM bill is insufficient if database costs or cold starts erase the gain. If the tradeoff is unfavorable, revise the target workload before building a sandbox engine.

## Release gates and operator actions

- Durability target for a single runtime host or single availability-zone loss is zero lost acknowledged receipts after regional head publication. Stop write admission on loss of the required durability level. Pause the owner before publication, transfer ownership, and resume the stale process. Crash again immediately after a successful publication and before the scheduler observes the wake. Compare every acknowledged receipt with the recovered ledger.
- Initial targets are worker recovery within 30 seconds and single-zone recovery within five minutes. A region outage means downtime. Restore from an independently retained backup into a fenced installation, report the measured recovery point and elapsed time, and keep external dispatch paused until the discrepancy window is reconciled.
- Expose inspect, pause dispatch, resume, resolve unknown with evidence, and retry an eligible effect. Record actor identity and reason for operator actions. Alert on oldest unprocessed envelope, alarm lateness, unknown outcomes, exhausted retries, artifact growth and backup age.
- Pin handler and state versions per object. Deploy readers for both formats, migrate by recorded revision with a canary cohort, then enable new writers. Keep a compatible handler for pending timers and replies. Drill rollback both before and after a state migration.
- Verify authorization and tenant isolation at admission, receipt reads, event streams, artifact access and executor dispatch. Cap stored bytes, queue depth, active effects and model spend. Exercise tenant export, deletion and backup retention policy. Keep credentials and raw prompts out of default diagnostics.
- Set numeric receipt, history and artifact retention from partner requirements before enrollment. Retain deduplication records through the documented client retry window. Test retries on both sides of expiry and publish the resulting behavior.

## Partner onboarding and workspace transfer tests

Give a developer with a prebuilt local stack a scripted model and a fake sandbox. Start the clock at their first CLI command. Have them send an approval request, advance a test clock to fire an alarm, interrupt a worker after a simulated tool accepts a command, and recover the receipt through the public API. Target five minutes to see the recovered outcome. Record installation time separately. Run the integration drill against real SQLite files and a conditional-write storage backend with two worker processes so an in-memory test double cannot mask a locking or restart bug.

Replay a small patch to a large repository with a warm checkout and again after sandbox replacement. Record bytes transferred, time to first command, checkpoint time and end-to-end cost for full restore and incremental sync. Verify the resulting workspace manifest in both runs. Use these results when choosing the adapter's transfer strategy.

Beta custom handlers are written in Rust. Applications written in other languages can invoke deployed objects through HTTP. During onboarding, record whether partners need to author custom handlers in another language or can use the built-in agent surface. Use that evidence to prioritize a remote handler protocol.

Port the [regression checklist](regressions.md) in milestone order. The non-agent approval object must pass regional failover and sleeping-alarm recovery before integrating a live sandbox.
