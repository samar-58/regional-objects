# Package gateway

Lets sandboxes install npm packages without giving them a network.

A native guest hands this process a listening socket from inside its own network namespace. The registry's name resolves to that socket there, so npm and Bun work, and write their lockfiles, as they would anywhere else. Every other address stays unreachable.

## Run it

```sh
cargo build --release --locked -p regional-registry
REGIONAL_REGISTRY_SOCKET=/run/regional/registry.sock \
REGIONAL_REGISTRY_CACHE=/var/lib/regional/npm \
  target/release/regional-registry
```

Run one per machine, as the same user as the worker. Then [configure the worker](../native-guest/README.md#install-npm-packages).

| Setting | Meaning |
| --- | --- |
| `REGIONAL_REGISTRY_SOCKET` | Absolute path of the Unix socket. Only this user can open it. |
| `REGIONAL_REGISTRY_CACHE` | Absolute path of a private cache directory |
| `REGIONAL_REGISTRY_CACHE_GIB` | Cache limit, 10 by default. The least recently used files go first. |
| `REGIONAL_REGISTRY_UPSTREAM` | Another public registry, instead of `https://registry.npmjs.org/` |

## What a command can do

- **Download** a package's metadata or archive. Nothing else has a path. Publishing, logging in, searching and audits are refused.
- **Send nothing with it.** Credentials, cookies, query strings and other headers are dropped, and each path is rebuilt from checked parts.

Downloads change nothing upstream, so a command that makes them can still be retried after a crash.

**A hostile command could still leak a little.** The registry sees the package names it is asked for, and a command could put data in them. Give agents only secrets you could afford to lose this way.

Archives are kept until the cache is full. Lists of versions are reused for five minutes, and longer if the registry is down. Clients check each archive against its lockfile. The gateway makes a new certificate each time it starts. Only sandboxes trust it, and its private keys stay in memory.

## Not supported

Private registries, registry credentials, Git dependencies, and install scripts that download from anywhere else.
