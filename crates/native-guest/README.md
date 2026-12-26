# Native Linux guest

Runs one offline command on the host's own Linux kernel, in a sandbox that exists only for that command. It works with small inline files and with durable workspaces, using BusyBox or a full Linux root that holds Bun, Node or Python.

It exists because of cost. The embedded guest boots an emulated Linux for every command. This one asks the kernel for a private copy of its own. Measurements for [short commands](../../qualification/fleet/README.md#native-guest-on-linux) and [builds](../../qualification/native/README.md)

## Choose a guest

| | Embedded guest | Native guest |
| --- | --- | --- |
| Runs on | macOS and Linux | Linux on x86-64 or ARM64 |
| Boundary | V8 and an emulated machine, then a syscall filter | Namespaces and a syscall filter |
| Shares the host kernel with commands | No | Yes |
| Durable workspaces, Bun, Node, Python | Yes, ARM64 programs under emulation | Yes, the host's own architecture |
| Browser previews | Experimental | No |

A kernel bug reachable through an allowed syscall could break the native boundary. This is the same kind of boundary containers rely on. Use it for commands from agents you operate. Neither guest is qualified for hostile tenants.

## Set it up

1. Install a **static** BusyBox. On Debian and Ubuntu that is `busybox-static`.
2. Build with `cargo build --release --locked -p regional-native-guest`.
3. On Ubuntu 23.10 or later, install the [AppArmor profile](apparmor.profile). Other distributions may need unprivileged user namespaces turned on.
4. Run the worker as an ordinary user. The guest refuses to start as root.
5. Point `REGIONAL_GUEST_CONFIG` at this file.

```json
{
  "native_linux": "/opt/regional/bin/regional-native-guest",
  "busybox": "/bin/busybox",
  "tenants": ["demo"]
}
```

### Add durable workspaces

Set `workspace_db`. This needs Linux 6.6 or later. The worker keeps a private copy of each open workspace in `workspace_copies`, which defaults to a directory beside the database, and updates only what changed between commands. It keeps up to 64 of them and rebuilds any that go missing, so allow disk space for the workspaces in use. Copies are deleted when the worker stops, or by the next worker after a crash.

### Use Bun, Node or Python

Replace `busybox` with a `toolchain`. Its root is any installed Linux tree with `/bin/sh`, such as an exported container image.

```sh
id=$(docker create oven/bun:1.3.1)
mkdir -p /opt/regional/roots/bun
docker export "$id" | tar -x -C /opt/regional/roots/bun --exclude='dev/*'
docker rm "$id"
```

```json
{
  "native_linux": "/opt/regional/bin/regional-native-guest",
  "toolchain": {"name": "bun", "root": "/opt/regional/roots/bun"},
  "workspace_db": "/var/lib/regional/artifacts.sqlite",
  "linux_isolation": {
    "cgroup_root": "/sys/fs/cgroup/regional",
    "memory_mib": 512,
    "pids_max": 128,
    "cpu_percent": 400
  },
  "tenants": ["demo"]
}
```

`linux_isolation` is required here, because nothing else limits how much memory these runtimes take. The worker hashes the whole root once at startup. Install it where the worker cannot write, and do not change it while a worker runs.

### Install npm packages

With a Bun or Node toolchain and durable workspaces, start the [package gateway](../registry/README.md) and add this to the configuration.

```json
"packages": {
  "registry": "/run/regional/registry.sock",
  "cache": "/var/lib/regional/packages"
}
```

An agent can then run `npm install` or `bun add`. Its workspace saves `package.json` and the lockfile, but not `node_modules`.

Before each command the worker looks for a lockfile. The first time it sees one, it installs the packages itself in a separate sandbox, from the manifests alone. Every agent with the same manifests, lockfile and toolchain then shares that copy, read-only. What one command changes in `node_modules` is gone when it ends.

- **Lockfiles:** `bun.lock` with Bun, `package-lock.json` with Node. Workspaces in a monorepo are included.
- **A broken lockfile** does not stop a command. Its output starts with `[packages were not installed]` and the reason, so an agent can fix it.
- **Limits:** `install_seconds` defaults to 300. `cache_gib` defaults to 20, and the least recently used installations go first.
- **Edits go to disk** in the cache directory instead of memory. A command is stopped if less than 1 GiB is free there.
- **A project that already saved its own `node_modules`** keeps it, and nothing is shared.

The toolchain root needs an `/etc/hosts` file, which exported container images have.

### Allow longer commands

Commands stop after 20 seconds unless you set `command_seconds`, up to 3600. The worker renews its claim every 15 seconds while a long command runs, so a lost worker is still replaced within about 35 seconds. The retry starts the command again from its original files. Nothing resumes partway.

A long command keeps running while the server restarts, as long as it is back within about 15 seconds. Upgrade servers before workers that use this, because an older server refuses renewals.

With a toolchain, long output is shortened to its start and end, where builds and tests report failures. Redirect it to a file in the workspace to keep all of it.

## Before it accepts work

The worker runs one command at startup and exits if the host cannot provide the sandbox. There is no unrestricted fallback. Docker's default profile blocks the namespaces this needs.

Every binary and the whole toolchain root are part of the execution fingerprint. Drain active attempts before changing them or switching guests.

## What a command gets

- An in-memory root with BusyBox or the read-only toolchain, `/work`, `/tmp` and a few devices. No other host files, and no host environment or processes.
- No network, apart from the package gateway if you configure one. BusyBox commands cannot open sockets. Toolchain commands can use loopback inside their own namespace, so tests can start a server.
- An ordinary user with no capabilities and no way to gain them.
- A syscall allowlist. New kernel interfaces are denied until someone adds them.
- With BusyBox and inline files, at most 64 processes, 64 KiB per file, 16 MiB in each of `/work` and `/tmp`, and 64 MiB of address space per process. Toolchains get larger limits, bounded by the cgroup.

A durable workspace is mounted as a private layer over the read-only copy. When the command ends, only the paths it touched go back to the worker, which checks and saves them with the result. Links must be relative and stay below their own directory, as in the embedded guest. A command that leaves another kind of link, a socket or a device fails without saving anything.

Everything a command starts is killed when it ends, including background processes and when the worker dies. With BusyBox, add [`linux_isolation`](../worker/README.md#linux-guest-isolation) for a hard limit on the memory and CPU of the whole command.

## Test it

```sh
cargo test -p regional-native-guest
cargo build --release -p regional-native-guest
REGIONAL_TEST_GUEST_BIN=$PWD/target/release/regional-native-guest node --test guest-shell/test/runner.test.mjs
```

The [isolation tests](tests/isolation.rs) try to escape, exhaust the host and leave processes behind. They need a host set up as above.
