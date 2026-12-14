# Offline React build with scoped dependencies

On 14 December 2026 the [verification drill](react_verification.py) built a [React 19.1.1 JSX project](fixtures/react) on both SQLite and the three-replica log. The worker ran Bun 1.3.1 in the offline Linux arm64 guest on macOS. The original workspace kept its digest and generation through both checks.

Each run installed five pinned npm archives on a fork. The guest checked that it had only loopback networking, that Bun skipped the project's postinstall hook, and that there was no prior bundle. Two tests validated a React element and the installed versions of `@jridgewell/resolve-uri`. The project used 3.0.0 directly. Its `@jridgewell/trace-mapping` dependency resolved 3.1.3 in its own `node_modules`. Both runs returned the same 69,167-byte browser bundle at `dist/app.js` with SHA-256 `e9aa7660aca915fc81646c314b47b1bda34680afe83b2e611f46179cd5230fa4`.

This covers pure JavaScript dependencies and Bun's browser bundler. Chromium, React DOM rendering, Vite and Next.js are outside this drill.

## Repeat the check

Follow the [Bun preparation steps](durable-bun.md#reproduce) through the toolchain build. Use the release binaries with log support, the matching embedded guest and the prepared `$work/tools` directory. On the trusted preparation machine, stage these public archives in a private directory. The [cache importer](../../ops/prepare_bun_cache.py) checks each SHA-512 digest against the [lockfile](fixtures/react/bun.lock) and verifies the extracted package identity before calling the worker. Only these staging commands need registry access.

```sh
archives=$(mktemp -d)
mkdir "$archives/@jridgewell"
curl -fsS https://registry.npmjs.org/react/-/react-19.1.1.tgz -o "$archives/react-19.1.1.tgz"
for spec in resolve-uri-3.0.0 resolve-uri-3.1.3 sourcemap-codec-1.6.0 trace-mapping-0.3.31; do
  curl -fsS "https://registry.npmjs.org/@jridgewell/${spec%-*}/-/$spec.tgz" \
    -o "$archives/@jridgewell/$spec.tgz"
done
for backend in sqlite log; do
  python3 -B qualification/unkernel/react_verification.py "$work/tools" "$archives" --backend "$backend"
done
```

## Supported lock entries

Use a single-project Bun v1 text lock. Keep each reviewed unscoped archive at `name-version.tgz` and each scoped archive at `@scope/name-version.tgz` under the archive directory. Use a real directory for the scope. The importer accepts stable numeric versions, lowercase npm names, default registry entries and dependency-only metadata. A nested location must point to a locked parent declaring that dependency. Repeated locations for an identical package and version reuse one cache entry if the dependency metadata and integrity agree. Different versions get separate entries.

The existing limits remain 256 lock entries, 8 MiB per file and 64 MiB across expanded tar streams. The importer rejects aliases, linked packages, custom registries, peer or optional dependency metadata, platform tags and native `.node` files. It never downloads packages or runs project code. To use an approved cache in a deployment, follow the [verification setup](../../docs/project-verification.md#operator-setup) for that tenant and scratch agent.
