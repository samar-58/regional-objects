# Native Linux guest

Runs one offline shell command on the host's own Linux kernel, in a sandbox that exists only for that command. It speaks the same inline protocol as [`guest-shell`](../../guest-shell/README.md) and passes the same contract tests.

It exists because of cost. The embedded guest boots an emulated Linux for every command. This one asks the kernel for a private copy of its own. [Measurements](../../qualification/fleet/README.md#native-guest-on-linux)

## Choose a guest

| | Embedded guest | Native guest |
| --- | --- | --- |
| Runs on | macOS and Linux | Linux on x86-64 or ARM64 |
| Boundary | V8 and an emulated machine, then a syscall filter | Namespaces and a syscall filter |
| Shares the host kernel with commands | No | Yes |
| Durable workspaces, Bun, Node, Python | Yes | No, inline files only |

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

The worker runs one command at startup and exits if the host cannot provide the sandbox. There is no unrestricted fallback. Docker's default profile blocks the namespaces this needs.

Both binaries are part of the execution fingerprint. Drain active attempts before changing them or switching guests.

## What a command gets

- An in-memory root with BusyBox, `/work`, `/tmp` and a few devices. No host files, environment or processes.
- No network. Sockets are denied and the namespace has no route.
- An ordinary user with no capabilities and no way to gain them.
- A syscall allowlist. New kernel interfaces are denied until someone adds them.
- At most 64 processes, 64 KiB per file, 16 MiB in each of `/work` and `/tmp`, and 64 MiB of address space per process.

Everything a command starts is killed when it ends, including background processes and when the worker dies. Add [`linux_isolation`](../worker/README.md#linux-guest-isolation) for a hard limit on the memory and CPU of the whole command.

## Test it

```sh
cargo test -p regional-native-guest
cargo build --release -p regional-native-guest
REGIONAL_TEST_GUEST_BIN=$PWD/target/release/regional-native-guest node --test guest-shell/test/runner.test.mjs
```

The [isolation tests](tests/isolation.rs) try to escape, exhaust the host and leave processes behind. They need a host set up as above.
