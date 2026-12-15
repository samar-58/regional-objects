# Prepare offline npm packages

[The package broker](../ops/package_broker.py) runs on a trusted Unix preparation machine with Python 3.11 or later. It turns a reviewed Bun lockfile into a reusable archive cache and can import a verified layer for a tenant. The guest stays offline. The broker does not invoke Bun, run install scripts, evaluate project code or modify a workspace.

## Review and fetch

Review the exact `package.json` and `bun.lock` files in a pinned source revision. Check that **every locked name, including transitive and scoped dependencies, is public**. A registry request reveals the package name and version. Integrity pins establish byte identity. They cannot establish whether code deserves trust.

Network access requires `--fetch` and the SHA-256 of the reviewed lockfile. Keep this digest in operator-controlled configuration. Passing a digest supplied by an untrusted task would defeat the review. This example uses the [React fixture](../qualification/unkernel/fixtures/react) from the repository root.

```sh
project=qualification/unkernel/fixtures/react
archives=$(mktemp -d)
reviewed=2038b76f0d3752b6426ec5ec5d2f517e5719631bb853be5521ada642de6ead48
python3 -B ops/package_broker.py "$project" "$archives" --fetch "$reviewed"
```

For each missing package the broker makes a direct HTTPS GET to `registry.npmjs.org` using a path derived from the validated package name and numeric version. It ignores proxy settings, npm configuration and project URLs. It supplies no registry credentials and rejects redirects, compressed HTTP responses, invalid status codes, oversized downloads and integrity failures. Socket operations have a 15-second timeout. A failed request stops preparation.

The broker verifies all existing hits before making a request. It compares SHA-512 against the lock, then uses the [existing importer](../ops/prepare_bun_cache.py) to check identities, archive paths, entry types and expansion bounds. Only after that succeeds can new archives become visible through create-only hard links. An interruption during publication can leave a subset of verified archives. Repeating the approved command rechecks and reuses those bytes.

## Reuse and import

Without `--fetch`, a missing archive fails immediately. This mode also accepts a manually populated directory with `name-version.tgz` and `@scope/name-version.tgz` files. To verify an archive set without importing, run

```sh
python3 -B ops/package_broker.py "$project" "$archives"
```

The output gives the exact manifest and lockfile SHA-256 values, downloaded archive count and compressed byte total for this lock. The command above performs no network or worker operations.

To publish a layer, point `REGIONAL_GUEST_CONFIG` at an authorized worker configuration for the correct artifact store. Supply both a tenant and a dedicated verification target. The broker invokes only the operator-selected `regional-worker import-layer`, by default the release binary from this checkout. Keep that binary and configuration outside project control. The worker may contact its configured storage service during import.

```sh
REGIONAL_GUEST_CONFIG=/etc/regional/bun.json \
  python3 -B ops/package_broker.py "$project" "$archives" \
    --tenant acme --agent checks --worker /usr/local/bin/regional-worker
```

Review the resulting verifier binding and follow [operator setup](project-verification.md#operator-setup). The broker never edits a deployment. The owner checks both manifest and lockfile hashes on each frozen install. A change to either requires preparing a matching layer. The verifier uses `--frozen-lockfile` and `--ignore-scripts` inside the disposable guest.

## Bounds and recovery

- Use a dedicated operator-owned directory outside the project on a local filesystem supporting advisory locks and hard links. A concurrent broker exits if the directory is busy. Keep caches separate across trust boundaries. Do not grant project writers access.
- The directory admits up to 4,096 files and scope directories combined and 512 MiB of stored archives. Each operation admits up to 256 locked locations, 8 MiB per file and 64 MiB each of compressed and expanded tar data. Allow extra free space for private staging.
- Corruption fails closed. A mismatch never overwrites a cached archive. If an interrupted process leaves a staging directory, or a cache is corrupt or full, select a fresh private directory and repeat the approved fetch. Retire old directories separately after verifying no import uses them.
- The importer supports the [tested Bun v1 lock subset](../qualification/unkernel/react-verification.md#supported-lock-entries) including compatible pinned root peers. Unsupported package layouts, native binaries, optional dependencies and install-time compilation remain outside this workflow. Full Vite and Next.js support has not been established.

Run the network-free tests with `python3 -B ops/test_package_broker.py`.

## Local qualification on 15 December 2026

The reviewed React fixture above fetched seven public archives totaling 1,256,811 bytes from the npm registry. A second pass without network permission reused all seven. The [React browser drill](../qualification/unkernel/react-verification.md) used those archives on SQLite and on the three-replica log. Each offline guest passed four tests, built the same 196,261-byte bundle and produced complete Chromium captures at 375, 768 and 1280 pixels. The source remained unchanged. The drill adds a synthetic lifecycle script to test that it stays disabled, so its manifest digest differs from the repository fixture.

One earlier capture under concurrent Rust test load exceeded the existing navigation deadline at 375 pixels. Both sequential runs used the original limits. Reserve separate capacity for browser work before relying on these timings.
