# Replicated object log

This crate is the commit path for the v2 runtime. It replaces publishing a whole SQLite snapshot to object storage on every turn. A turn appends one entry holding only the pages it changed. The owner acknowledges the turn once a majority of replicas have stored that entry durably. Object storage keeps the ownership epoch and, in a later milestone, compacted snapshots. It is not on the per-turn path.

The rules are Raft's log replication, with leader election replaced by an external epoch source. The source is the existing conditional-write ownership record, which issues each key a strictly increasing epoch.

## Data model

- **Entry** `{seq, epoch, payload}`. Seq starts at 1 and has no gaps. Epoch is the epoch of the owner that *created* the entry. A new owner that inherits an entry never rewrites its epoch. Epochs never decrease along a log.
- **Payload** is either `Turn {due, delta}` or `EpochStart`. A delta lists `(pgno, page image)` pairs and the database size in pages after the transaction. Applying the pages and setting the file length reproduces the database, exactly as a SQLite WAL checkpoint would.
- **Chain hash** `h(seq) = SHA-256("regional-log/entry/v1" ‖ h(seq-1) ‖ encode(entry))`, with `h(0) = 0³²`. A position `(seq, epoch, hash)` identifies a whole log prefix.
- **Encoding.** `Entry::encode` and `Entry::decode` define the only wire and disk format. Every integer is big-endian. Decode rejects trailing bytes, impossible page counts and invalid deltas.

## Replica contract

A replica stores, for each key, a promise (the highest epoch it has sealed or accepted) and the key's entries. `plan_seal` and `plan_append` are the normative rules. A durable replica must:

1. Load `KeyMeta` (the promise and the position of every entry) for the key, under that key's lock.
2. Compute the plan.
3. Apply the plan atomically: persist the new promise, delete entries with `seq >= truncate_from`, then append the new entries. The promise is persisted even when the reply is `Mismatch`.
4. Make that change durable (fsync) **before** replying. A reply always describes durable state.

`Invalid` means the request is malformed, and retrying it unchanged will fail again. `Unavailable` means the outcome is unknown. Reads need no fencing. `due` is only a hint.

## Owner contract

`Leader::recover(key, epoch, replicas)`:

1. Seal every replica at `epoch` and wait for a majority. Any `Fenced` reply aborts.
2. Among the sealed replies, choose the last position with the highest `(epoch, seq)`. Read that log from a replica reporting exactly that position, and verify its chain.
3. Append `EpochStart` under the new epoch and wait for a majority. Committing it commits everything inherited.

`Leader::append(payload)` sends each replica everything after the last position known to match it, and returns once a majority has stored the new entry. A `Mismatch` reply rewinds that replica once to its own last position, if that position is on our log, and then to genesis.

`Leader::confirm()` is a read barrier, like Raft's ReadIndex. It re-seals a majority at the leader's own epoch. Success proves that no newer owner had sealed a majority, so `log()` was the committed state at some point during the call. `committed_empty(key, …)` decides that a key has no committed entries without taking ownership. A committed entry is on a majority, and any two majorities intersect, so a majority of empty logs proves nothing is committed.

Any error poisons the leader and truncates `log()` back to its committed prefix. A poisoned leader must be discarded, and the key recovered under a **new** epoch. **An epoch must never be passed to `recover` twice.** Reusing one could create two different entries at the same `(epoch, seq)`, which breaks log matching.

## Guarantees and their argument

- **A committed entry is never lost.** It is on a majority. A later owner's seal majority intersects that majority, and the most up-to-date log in the sealed set contains every committed entry (Raft's leader completeness).
- **A fenced owner cannot commit.** A majority has promised a higher epoch, and any majority the old owner could reach includes one of those replicas.
- **Reordered or duplicate requests are harmless.** A replica truncates only at the first entry that conflicts, never for a matching prefix.
- **Uncertain outcomes are explicit.** `NoQuorum` from `append` means the entry may be committed (stored on a replica that a later seal includes) or lost. The runtime reports such a turn as unconfirmed and resolves it by receipt lookup after recovery. Effects run only for turns that were acknowledged cleanly.

## Page capture and the runtime

With the `sqlite` feature, `wal::capture` reads the pages one committed transaction wrote from an object database in WAL mode (see `src/wal.rs` for its preconditions). The runtime's `LogBackend` (`crates/runtime`, feature `replicated-log`) currently diffs each published image against the previous one instead, which needs no change to the runtime's local storage. Both produce the same `PageDelta`. `LogBackend` answers a turn's head check from the owner's memory, because publication is fenced, and puts reads through `confirm`.

## Milestone 1 limits

- The leader keeps the whole log in memory, and recovery reads it all. Compaction into a base snapshot is milestone 2.
- Fan-out uses one OS thread per replica call. A pooled or async transport replaces it later.
- One append per key is in flight at a time. Appends for different keys run in parallel, and a replica may group-commit them.

Run `cargo test -p regional-log`.
