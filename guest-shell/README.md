# Guest shell runner

An opt-in, offline shell for the agent worker. The default host uses one disposable Node process per invocation. The [experimental Rust/V8 host](../guests/embedded/README.md) embeds the same [runner](src/runner.mjs) and protocol. It boots an [unkernel](https://github.com/pithings/unkernel) Linux guest from the bundled kernel and initramfs, which provide busybox. Nothing is downloaded. The guest runs `sh -c <command>` in an in-memory `/work` holding the request's files. The runner prints the result and exits.

The minimal BusyBox guest starts with only a root account. Before interpreting caller text, the runner creates an ephemeral UID and GID 1000 account, sets `no_new_privs`, switches to that user and uses `/tmp` for its home. Supervisor setup runs inside the disposable guest. Host isolation remains necessary.

## Invoke

```sh
npm ci                      # once; installs the pinned unkernel 0.3.0-261130-3ef745b (no other dependencies)
printf '%s' '{"command":"sort names.txt","files":{"names.txt":"b\na\n"}}' | ./bin/guest-shell
# {"text":"a\nb\n","exit_code":0,"files":{"names.txt":"b\na\n"}}
```

`bin/guest-shell` runs:

```
node --experimental-wasm-jspi --disable-warning=ExperimentalWarning \
     --permission --allow-fs-read=<this directory> \
     --max-old-space-size=128 --max-semi-space-size=16 \
     <this directory>/src/main.mjs [--timeout-ms=N] [--memory-mib=N] [--no-jit]
```

The Node entry point requires Node 24.6 or later. `--timeout-ms` sets the internal command limit: the default is 20000, and values from 100 to 600000 are accepted. `--memory-mib` sets the guest RAM: the default is 64, and values from 32 to 512 are accepted. Any other argument is rejected. The caller should still kill the process on its own deadline and pass a minimal environment. The runner clears its environment before reading the request.

`--no-jit` tells Unkernel to interpret arm64 guest programs. This reduces host memory use for short commands and can slow CPU-heavy commands enough to hit the same deadline. The Linux kernel still runs as WebAssembly. The default enables Unkernel's JIT. The [worker configuration](../crates/worker/README.md#offline-guest-and-external-agents) selects this setting for a deployment.

## Contract

- **stdin:** one JSON object with exactly the keys `command` (a non-empty string of at most 4096 UTF-8 bytes, with no NUL) and `files` (an object mapping a path to text). The input is limited to 2 MiB and must be valid UTF-8 without lone surrogates.
- **stdout on success (exit 0):** exactly one line, `{"text","exit_code","files"}`.
  - `text` holds stdout and stderr, interleaved in order. It is decoded as lossy UTF-8 and cut to 4096 bytes on a character boundary, the same way as the worker's `command_result`.
  - `exit_code` is the command's status from 0 to 255. A signal gives 128+N.
  - `files` is the complete final contents of `/work`, sorted. Files the command deleted are absent. A non-zero exit code still counts as success for the runner.
- **Failure:** nothing is written to stdout. stderr ends with `{"error":code,"message":...}`.
  - Exit code **2**: the request was rejected before boot. The codes are `invalid_request`, `encoding`, `path` and `file_limit`.
  - Exit code **3**: the run failed. The codes are `file_limit`, `path`, `encoding`, `unsupported_entry`, `output_limit`, `timeout` and `guest_failure`.
  - No partial file map is ever returned.

**Paths.** Paths follow the regional-agent grammar in `crates/agent/src/lib.rs`: at most 240 bytes, made of `/`-separated segments. Each segment has 1 to 64 characters from `[A-Za-z0-9._-]` and is not `.` or `..`. A key cannot also be another key's directory. Input and output paths are both checked.

**Limits.** At most 64 files, and at most 4096 bytes of valid UTF-8 per file. A UTF-8 BOM is kept as content. Both inputs and the final state are checked.

**Unsupported entries.** A symlink anywhere in the final `/work` fails the run. Empty directories are dropped, because they have no file key. File modes are not kept.

## Isolation and bounds

- The guest has no network device (loopback only), no host commands, and no host mounts other than the in-memory `/work`. Its environment is fixed: `HOME`, `PATH`, `TERM` and `LANG`. Its stdin is empty.
- The Node permission model gives the runner read access to this directory only. It has no filesystem writes, child processes, workers, WASI or native addons.
- Guest RAM defaults to 64 MiB. The JS heap is capped at 128 MiB. A typical run peaks at about 185 MB RSS and takes about 250 ms of wall time.
- While the command runs, a `/work` file cannot grow past 64 KiB (`EFBIG`), and `/work` can hold at most 256 entries (`ENOSPC`). Temporary files may exceed the final limits as long as the command removes them.
- Captured output over 1 MiB kills the command and fails the run with `output_limit`.

## Test

```sh
npm test    # protocol unit tests plus end-to-end runs of bin/guest-shell, each in a fresh process
```
