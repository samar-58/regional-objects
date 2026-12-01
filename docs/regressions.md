# Regression cases carried forward from the TypeScript prototype

The local prototype's durability.test.ts, review-fixes.test.ts and review-fixes-2.test.ts contain concrete scenarios for these ports. Preserve the observable outcomes. The multi-host publication tests below extend the original single-database tests. Prototype timings and projected savings require fresh measurements on the Rust runtime.

## Object layer first

- Race duplicate ingress and compare receipts. Reusing an ID with altered input must conflict. A read-only inspection of a missing object must leave storage and ownership unchanged.
- Stall owner A before commit, let B take over, then resume A. Test local SQL fencing, conditional heartbeat failure, rejected stale publication, and denial of new dispatch claims. Retain uncertainty for a previously claimed external operation. A lease cannot retract an in-flight request.
- Kill between staging and publishing, between publishing and replying, and between publishing an alarm and observing the scheduler notification. Recover the exact committed revision, deduplicate the command, and fire the correct alarm generation after all workers restart.

## Agent and host file tools

- Publish the assistant message and every pending tool intent together. Claim pending work only while its run is active, marking it started before dispatch. Simulate cancellation from another connection between successive tools, during model retry backoff and during a model call. Abort the request when supported and suppress late completions. Duplicate model calls may incur cost.
- Recover pending work. Retry started reads when that is valid for their declared semantics. Reconcile started mutations by stable provider ID or return a structured unknown outcome to the model. For SQLite-only file edits, commit the edit and its completion together. Reject unknown fields, bad types and unknown tools as structured errors.
- Keep provider secrets in host-managed credential storage. Persist references where needed. Host file tools operate directly on the canonical workspace without allocating a guest.

## External sandbox qualification

- Persist a working copy's last agreed revision. Compare baseline, current canonical state and executor changes, serialize synchronization for that working copy, and allow commands to overlap. Preserve unrelated edits and surface competing edits to the same path. Test redirected output, pipeline overlap and deletion racing a host edit.
- Apply deletions deepest-first and creations parent-first. Test swaps in both directions, ancestor conflicts, replacement of read-only files, and directory permission changes. On any unreadable subtree abort before publishing, preserve canonical data and invalidate the scan. Run permission tests as an unprivileged user. Exclude executor-local build caches from canonical deltas.
- Attribute each child execution to its originating tool call. Test an early-exiting pipeline consumer, missing binary (127), timeout (124), and a descendant that inherits output descriptors. Observe command exit independently of pipe EOF. Bound output draining and verify termination of the provider's execution group. Check the actual provider cleanup boundary before enabling this capability.
- Benchmark a revision journal against full scans on a large repository with a small change. Recover from a dropped filesystem notification by reconciling against the persisted baseline. Publish one complete manifest only after a successful sync.

## Optional lightweight shell and filesystem

If a lightweight guest is introduced after beta qualification, test acknowledged writes across hard process and host loss, explicit sync, open handles after unlink, Unicode subtree rename/delete, and immediate visibility of host-created files after a negative guest lookup. Specify buffered-write durability before enabling it. A Wasm Linux guest and process-level pipeline escalation are optional implementations. Neither is a dependency for the object runtime or the first provider-backed shell.
