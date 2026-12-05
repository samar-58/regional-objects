# Replicated object log

This crate is the commit path for the v2 runtime. It replaces publishing a whole SQLite snapshot to object storage on every turn. A turn appends one entry holding only the pages it changed. The owner acknowledges the turn once a majority of replicas have stored that entry durably. Object storage keeps the ownership epoch; it is not on the per-turn path.

The rules are Raft's log replication and snapshot compaction (`InstallSnapshot`), with leader election replaced by an external epoch source. The source is the existing conditional-write ownership record, which issues each key a strictly increasing epoch.

## Data model

- **Entry** `{seq, epoch, payload}`. Seq starts at 1 and has no gaps. Epoch is the epoch of the owner that *created* the entry. A new owner that inherits an entry never rewrites its epoch. Epochs never decrease along a log.
- **Payload** is either `Turn {due, delta}` or `EpochStart`. A delta lists `(pgno, page image)` pairs and the database size in pages after the transaction. Applying the pages and setting the file length reproduces the database, exactly as a SQLite WAL checkpoint would.
- **Chain hash** `h(seq) = SHA-256("regional-log/entry/v1" ‖ h(seq-1) ‖ encode(entry))`, with `h(0) = 0³²`. A position `(seq, epoch, hash)` identifies a whole log prefix.
- **Base (snapshot)** `{pos, turns, due, image, digest}`. Represents the committed state after applying every entry with `seq <= pos.seq`:
  - `image` is the materialized database image of all turns `<= pos.seq` (possibly empty).
  - `turns` counts the `Payload::Turn` entries `<= pos.seq` (the runtime's published revision).
  - `due` is the due time of the last `Payload::Turn` `<= pos.seq` (`EpochStart` leaves it unchanged).
  - `digest = SHA-256("regional-log/base/v1" ‖ image)` is verified whenever a base is read or installed (`Base::verify`).
- **Log representation.** A replica's log for a key is an optional `Base` followed by a contiguous tail (`seq > base.pos.seq`). `KeyMeta` carries `promised`, `base: Option<LogPos>`, and `tail: Vec<LogPos>` where `tail[i]` has seq `base_seq + 1 + i`.
- **Encoding.** `Entry::encode` and `Entry::decode` define the only wire and disk format. Every integer is big-endian. Decode rejects trailing bytes, impossible page counts and invalid deltas.

## Replica contract

A replica stores, for each key, a promise (the highest epoch it has sealed or accepted), an optional compacted `Base`, and the contiguous tail entries after `base.pos.seq`. `plan_seal`, `plan_append`, and `plan_install` are the normative rules. A durable replica must:

1. Load `KeyMeta` (the promise, optional base position, and tail positions) for the key, under that key's lock.
2. Compute the plan.
3. Apply the plan atomically:
   - `seal`: persist the new promise; report `last` (tail's last entry or `base`) and `base`.
   - `append`: persist the new promise (even on `Mismatch`), delete tail entries with `seq >= truncate_from`, append the new tail entries, and optionally fold committed tail entries `<= plan.compactable` into a new `Base` and delete the folded entries inside the same atomic commit.
   - `install`: persist the new promise; verify `base.verify()` and `base.pos.epoch <= leader_epoch`; apply `AdvanceBase` (keep tail entries `> base.pos.seq`), `ReplaceAll` (drop tail and install `base`), or `Noop` (when already at or beyond `base.pos.seq`).
4. Make that change durable (fsync) **before** replying. A reply always describes durable state.

Additional RPC rules:
- **`AppendRequest.commit`** carries the highest seq the leader knows is committed (`0` if unknown). On `AppendReply::Ok { matched }`, `plan_append` returns `compactable = min(req.commit, matched)` when `> base_seq`, else `0`. A store folds the compactable tail prefix (`<= compactable`) with `fold_base` once `compactable - base_seq >= threshold` (default 256 entries) or the compactable tail's delta bytes reach the byte threshold (default 4 MiB).
- **`read(key, from, max)`** returns `ReplicaError::Invalid("compacted")` whenever `from <= base.seq`.
- **`base(key)`** returns the replica's `Option<Base>` (verified).
- **`hints` and `due`**: the last position is the tail's last entry or `base.pos` if the tail is empty; `due` is the last `Payload::Turn` in the tail, falling back to `base.due` if the tail has no turn.
- `Invalid` means the request is malformed, and retrying it unchanged will fail again. `Unavailable` means the outcome is unknown. Reads need no fencing. `due` is only a hint.

## Owner contract

`Leader::recover(key, epoch, replicas)`:

1. Seal every replica at `epoch` and wait for a majority. Any `Fenced` reply aborts.
2. Among the sealed replies, choose the last position with the highest `(epoch, seq)` (a replica's last position is its tail's last entry or its base position).
3. From a source replica reporting that exact position, fetch its `Base` (if any) via `base()`, verify its digest, then read and verify the tail from `base.seq + 1` up to the target, chaining from `base.pos.hash`.
4. Append `EpochStart` under the new epoch and wait for a majority. Committing it commits everything inherited and sets `commit` to the `EpochStart` seq. The leader keeps the base metadata (`pos`, `turns`, `due`) and holds the recovered base image until the caller takes it once via `take_base_image()`. `log()` returns the tail; `base()` returns the base metadata.

`Leader::append` / `Leader::append_batch` sends each replica the new entries along with `commit` and returns once a majority has stored them, then advances `commit` and trims committed tail entries beyond `retain_window` (default 1024 entries), advancing the leader's metadata-only `base` and clearing any untaken `base_image`.

- On `Mismatch { last }`, the leader rewinds to `last` if `last` matches its `base` or retained tail; otherwise if it has no base, it rewinds to genesis; if it has a base and `last.seq >= base.seq`, it first retries from `base.seq`; if the replica is behind `base.seq` or still mismatches, the leader fetches a base from another replica whose `base.pos` is on this leader's committed history (`base_seq <= seq <= max_committed_seq` with matching hash and valid digest), sends `install`, and then appends the tail after that base. If no suitable base exists, the replica is treated as unavailable for the round and quorum may still succeed.

`Leader::confirm()` is a read barrier, like Raft's ReadIndex. It re-seals a majority at the leader's own epoch. Success proves that no newer owner had sealed a majority, so the leader's state was the committed state at some point during the call. `committed_empty(key, …)` decides that a key has no committed entries without taking ownership by querying `hints` across a majority (treating a key with a base as non-empty).

Any error poisons the leader and truncates `log()` back to its committed prefix. A poisoned leader must be discarded, and the key recovered under a **new** epoch. **An epoch must never be passed to `recover` twice.** Reusing one could create two different entries at the same `(epoch, seq)`, which breaks log matching.

## Guarantees and their argument

- **A committed entry is never lost.** It is on a majority (either in a replica's tail or folded into its durable `Base`). A later owner's seal majority intersects that majority, and the most up-to-date log in the sealed set contains every committed entry (Raft's leader completeness).
- **A fenced owner cannot commit or install.** Both `append` and `install` enforce the same promise check (`leader_epoch < promised => Fenced`), so once a majority promises a higher epoch no older owner can reach a majority or overwrite state on any sealed replica.
- **Compaction only folds committed, matching prefixes.** A replica folds only entries `<= min(req.commit, matched)` computed on `AppendReply::Ok`. Because `req.commit` was already committed on a majority and `matched` verified the chain hash against this replica's log, every folded entry is permanently committed and identical across all replicas.
- **`plan_append` with `prev_seq < base.seq` is safe.** Every entry `<= base.seq` is committed. By leader completeness, any leader whose `leader_epoch >= promised` holds the exact same committed prefix `<= base.seq`, so skipping request entries `<= base.seq` and chaining the remaining entries from `base.pos` (while checking monotonic epochs) produces the identical hash chain and truncation point.
- **`install` never discards committed entries.** If the replica already has a matching hash at `base.pos.seq`, `AdvanceBase` keeps all tail entries `> base.pos.seq`; if the replica's base is already at or beyond `base.pos.seq`, `Noop` changes nothing. Only when the replica has neither a matching entry at `base.pos.seq` nor a newer base does `ReplaceAll` discard conflicting/stale entries and replace them with the verified committed base.
- **Leader memory bounding and base-assisted catch-up preserve safety.** Trimming drops only committed entries `<= commit` beyond the retain window while preserving `base` metadata (`pos`, `turns`, `due`). When catching up a lagging replica, the leader verifies the peer base's digest and checks that `base.pos` matches a committed position at or after `leader.base`, ensuring only verified committed snapshots on the leader's history are ever installed, followed immediately by the contiguous tail.
- **Reordered or duplicate requests are harmless.** Both `append` and `install` never truncate matching prefixes or newer entries/bases.
- **Uncertain outcomes are explicit.** `NoQuorum` from `append` means the entry may be committed (stored on a replica that a later seal includes) or lost. The runtime reports such a turn as unconfirmed and resolves it by receipt lookup after recovery. Effects run only for turns that were acknowledged cleanly.

## Page capture and the runtime

With the `sqlite` feature, `wal::capture` reads the pages one committed transaction wrote from an object database in WAL mode (see `src/wal.rs` for its preconditions).

Run `cargo test -p regional-log --offline` (and `--features sqlite`).
