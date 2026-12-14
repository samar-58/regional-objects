# Run the personal runtime on one Linux host

Use this for a trusted single-tenant installation with Docker Compose v2, Git, Bash and Python 3.11+. The [Railway launcher](railway/README.md) also runs on a Linux host with a persistent Docker volume. It starts one SQLite owner and one shared worker. The embedded guest requires Linux seccomp. The image build and startup both run a guest probe. Investigate a failing probe before accepting work.

## Build a private image

Run from a clean checkout of the desired commit. The build context comes from `HEAD`. It includes the worker, API, offline shell and maintenance tools. Build on a machine with enough memory and disk for the Rust toolchain. Building the image needs network access. Running a project inside the guest uses no registry or external network.

```sh
work=$(mktemp -d)
export REGIONAL_IMAGE="regional-objects:$(git rev-parse --short HEAD)"
ops/railway/deploy.sh --prepare "$work/context"
docker build --tag "$REGIONAL_IMAGE" "$work/context"
```

For Bun, set `REGIONAL_BUN_TOOLS` to the [prepared directory](../qualification/unkernel/durable-bun.md#reproduce) **before** preparing the context. Rebuild for any change to the packaged images and use a distinct image tag per variant. Keep the context and image private. If building elsewhere, transfer the image for the target host architecture with `docker save` and `docker load`. The [Compose file](single-host.compose.yaml) only uses a local image.

## Start a fresh installation

For a new instance, generate a token once with `openssl rand -hex 32`. Store it in a secret manager and export it as `REGIONAL_TOKEN` in the deployment shell. Keep the same token across restarts. Anyone with the token or Docker access can read or replace every workspace.

Leave `REGIONAL_VERIFIERS` unset for shell only. If the image includes Bun, a single-project example is `export REGIONAL_VERIFIERS='[{"tenant":"owner","agent":"checks","profile":"bun"}]'`. Set `REGIONAL_CHECK_AGENTS='{"personal":"checks"}'` in Ferry after confirming a check. Frozen installs need a [matching verified layer](../docs/project-verification.md#operator-setup). Leave Chromium disabled on a 512 MB host.

```sh
docker compose -f ops/single-host.compose.yaml config --quiet
docker compose -f ops/single-host.compose.yaml up --detach --wait
curl --fail --silent --show-error http://127.0.0.1:8080/ready
```

Only loopback exposes port 8080. Use `REGIONAL_URL=http://127.0.0.1:8080` for a Ferry process on the host. For a separate Ferry service, terminate HTTPS at a reverse proxy that can reach this loopback address. Protect the bearer token and allow enough time for uploads and guest checks. Verify a shell command and a pinned check, then confirm the source digest is unchanged. Watch `runtime_volume` in the service logs. Docker volumes can share the host filesystem, so check host capacity too.

## Move an existing installation

1. Drain Ferry and stop all writers. Keep a private backup of each service's volume, including SQLite journals. Preserve the workspace count, verification mappings, cache bindings and the corresponding image inputs.
2. Follow the [paired snapshot and restore procedure](README.md#tree-workspaces) on a working copy. Restore the verified directory as `regional/` at the root of a fresh data volume before starting Compose. Give UID and GID 10001 access to the directory and both database files. Keep the same Compose project name across restarts.
3. Start one owner in isolation with the original settings. Check workspace heads, files, receipts, capabilities and a known build. Reconcile pending work before pointing Ferry at the new HTTPS endpoint. Ferry's task database, encryption key and provider settings are separate.
4. Retain the old volume offline for rollback. If new writes have been accepted, reconcile them before rolling back. Keep one writer per volume. Avoid `docker compose down -v`, which deletes the named volume.
