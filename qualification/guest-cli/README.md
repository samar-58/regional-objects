# Claude Code in an Unkernel guest (optional compatibility check)

Runs the real, pinned Linux build of Claude Code inside a disposable Unkernel guest and checks that it completes one tool round trip against a **synthetic, offline** Anthropic Messages peer. It is an experiment beside `guest-shell/`. It does not change that runner or its offline contract.

## Run

```sh
(cd guest-shell && npm ci)                 # once: the pinned unkernel this reuses
qualification/guest-cli/guest-cli          # [--memory-mib=N (default 512)] [--timeout-ms=N (default 180000)]
```

Node 24.6 or later is required. The command prints one JSON report to stdout and exits 0 only if every check passed.

1. **`prepare.mjs` (network).** Downloads the inputs into `$GUEST_CLI_CACHE`, which defaults to `<os tmpdir>/regional-guest-cli` and uses about 392 MB. It skips anything already cached and verified. All pins are in `pins.mjs`.
   - `@anthropic-ai/claude-code-linux-arm64-musl@2.1.334` from registry.npmjs.org. Its npm `sha512` integrity is checked. Only the `claude` member is extracted, and its size and SHA-256 are checked too.
   - The Alpine image (`alpine-3.24.4-1126495fedd7c694`) from the unkernel release that matches guest-shell's `0.3.0-261130-3ef745b`. It is fetched with `fetchDistro`, which checks the release index, and its size and SHA-256 are also pinned.

   Nothing is copied into the repository.
2. **`run.mjs` (offline).** Runs under `node --permission`. It can read only this directory, `guest-shell/` and the cache. It cannot write to the host, spawn processes, start workers or load addons. It clears its environment and re-hashes the cached inputs. Then it boots Alpine as uid 1000 with:
   - `claude` on a read-only in-memory mount at `/opt/cc`
   - `/work` as an in-memory workspace holding one file, `input.txt`, which contains a random nonce
   - `HOME=/home/user`, `ANTHROPIC_BASE_URL=http://model.synthetic` and `ANTHROPIC_API_KEY=synthetic-not-a-credential`

   It then runs `claude -p … --output-format json --allowedTools Read,Write --max-turns 4`.

**Network scope.** The guest's only backend resolves one name, `model.synthetic`, to `10.77.0.1`. It connects only to port 80 there, and that connection is an in-memory pipe to an `http.Server` in the same process. No host port is opened. Every other name gets NXDOMAIN and every other TCP connection is refused. The backend has no UDP.

**Synthetic peer.** It streams scripted replies over SSE:
1. `tool_use Read /work/input.txt`
2. `tool_use Write /work/output.txt`, with `echo <nonce>`. The nonce is parsed from the Read `tool_result`, so the content proves the guest really read the file.
3. `end_turn` with the text `SYNTHETIC-DONE`.

**Checks.**
- Claude Code exits 0 with `result == "SYNTHETIC-DONE"` and `is_error == false`.
- The Read result contains the nonce and the Write result is not an error.
- On the host, `/work/output.txt` equals `echo <nonce>\n` and `input.txt` is unchanged.
- Every request carried the fake key.
- A second exec in the same guest finds that `wget http://example.com/` and `wget http://192.0.2.1/` both fail, and the backend logged both as refused.

## Use your Anthropic API account

From the repository root, run the following in zsh. The prompt hides the key. A subshell drops the variable when the command finishes.

```zsh
(
  read -rs 'ANTHROPIC_API_KEY?Anthropic API key: '
  printf '\n'
  export ANTHROPIC_API_KEY
  qualification/guest-cli/guest-cli --live
)
```

If the host already has `ANTHROPIC_API_KEY` exported, run `qualification/guest-cli/guest-cli --live` directly. An optional single argument supplies your prompt, for example `qualification/guest-cli/guest-cli --live 'Read /work/input.txt and summarize it.'` An automation may also supply the key on stdin when the variable is unset.

The real Linux CLI uses Sonnet, up to four CLI turns, and the CLI's $0.50 budget setting. The default task reads a generated value from the guest's private workspace and verifies the model's reply contains it. Requests and responses are billable to the supplied API account. The output reports the result, upstream HTTP statuses, turn count, and the CLI's cost estimate.

The guest receives a disposable credential. A host relay authenticates it and streams Messages requests to the fixed HTTPS Anthropic endpoint with the real key. Only the API version and optional beta selection accompany the request. Redirects are disabled. The relay admits up to six requests, caps request bodies at 1 MiB and accepts at most 4,096 output tokens per request. The guest has access to Read and Write. The workspace and conversation are temporary. This launcher runs independently of the regional worker.

## Measured (2026-12-02, macOS 26 arm64 host, Node 24.6.0)

| Guest RAM | Result | Claude exec | Host peak RSS | Guest after run |
| --- | --- | --- | --- | --- |
| 512 MiB (3 runs) | pass, 3 turns, 3 `POST /v1/messages?beta=true` (stream, 12 tools, UA `claude-cli/2.1.334`) | 14.3–16.6 s | 728–791 MB | 7 MiB used, 114 MiB cache |
| 256 MiB | pass | 15.4 s | 783 MB | 7 MiB used, 89 MiB cache |
| 128 MiB | fail: SIGSEGV (signal 11) after 0.25 s | — | 564 MB | — |

- Boot takes about 55 ms.
- A first `prepare.mjs` takes 19 s. That includes downloading the 181 MB tarball and verifying it. Later runs re-hash the cache, which adds about 1–2 s.
- No off-route traffic was attempted by Claude Code itself (`refused` holds only the probe's two entries). The run sets `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC`, `DISABLE_TELEMETRY`, `DISABLE_ERROR_REPORTING` and `DISABLE_AUTOUPDATER`.

## Gaps

- The measured offline results use a scripted peer. Live mode connects to Anthropic over HTTPS from the host relay.
- **Only Read and Write are exercised.** The Bash tool does not work in this image. Alpine ships only busybox `sh`, and Claude Code then reports "No suitable shell found", which was observed in the earlier experiment. Supporting it needs pinned `bash` (plus readline and ncurses libs) on a read-only tool mount. Other tools, MCP, hooks, interactive TTY mode and permission prompts are untested, because the run allows tools only through `--allowedTools`.
- **Resources.** Host memory is about 0.75 GB per run, because the 388 MB binary is held in a `MemoryFs` and this runner sets no JS heap cap. Guest RAM must be at least 256 MiB. Each run takes about 15 s for three turns. All of this is far above guest-shell's 64 MiB default and ~185 MB RSS. Disk use is the ~392 MB cache.
- **Not integrated.** This is not wired into guest-shell's JSON protocol or the agent worker. Only the arm64 musl build is pinned, which the aarch64 guest needs whatever the host is.
- **Licence.** The Claude Code binary is proprietary (`SEE LICENSE IN LICENSE.md`). It is fetched by each user and never redistributed.
