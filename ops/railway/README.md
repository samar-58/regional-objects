# Personal Railway deployment

This service runs one trusted user's offline commands in the embedded Unkernel guest. It provides an authenticated HTTP API for `agent/owner/personal`. There is no model account, GitHub grant, interactive terminal or web dashboard in this image. A bearer token grants full access to that workspace. Keep it private.

The launcher sets `REGIONAL_WORKSPACE_DB` to the worker artifact database after preparing all configured agents. The same token can import archives, replace files and fork between those workspaces. Review the [workspace API upgrade steps](../../docs/workspace-api.md) before updating existing installations. Client and reverse proxy limits may be lower than the runtime limits.

## Use the linked deployment

From this repository on a computer signed into the linked Railway project, run

```sh
bunx @railway/cli@5.81.1 run --no-local -s runtime -- python3 -B ops/railway/run.py 'pwd && ls -la'
```

Each command starts in `/work`. Files persist between calls. The CLI supplies the generated service domain and token to the local helper. Verify the linked project with `bunx @railway/cli@5.81.1 status` before using it. The public `/ready` endpoint returns HTTP 200 with an empty body when the owner is ready. Agent routes require authentication.

## Deploy

Create or link a Railway project with an empty service named `runtime` in the `production` environment. Attach one persistent volume at `/data`, leave replicas at one, and generate a Railway HTTPS domain. Use the HTTP health check at `/ready` with a 90 second timeout. If the service sleeps, a new request can incur a cold start. Alarms require a running owner, so keep this deployment for on-demand tests. Set these service variables before the first upload.

- `REGIONAL_TOKEN` must be a secret containing 64 random lowercase hexadecimal characters. Generate it once with `openssl rand -hex 32` and store it in Railway's variables. Rotating it requires restarting the deployment.
- Optionally set `REGIONAL_WORKSPACE_COUNT` to 0–32 (default 0) to prepare additional durable workspaces named `workspace_1` through `workspace_N`. The existing `personal` workspace remains available. The same trusted token controls all of them. Decreasing this value removes grants and preserves stored data.
- Optionally set `REGIONAL_SHELL_PREBOOT_MS=2000` to prepare one [single-use BusyBox guest](../../crates/worker/README.md#single-use-busybox-preboot) after a shell command. The limit is 1–10,000 ms from completion, including boot. Leave it unset to keep zero idle guests. A prepared process uses memory and CPU even when no request arrives. Verification pools always start cold. Drain active shell attempts before changing this setting.
- `RAILWAY_DOCKERFILE_PATH` selects `ops/railway/Dockerfile`.

Run `ops/railway/deploy.sh` from the repository to upload only the committed source and lockfiles used in the Docker build. This does not push a branch to GitHub. The container listens on Railway's assigned port, checks the embedded guest before opening the listener, and stops if the API or worker exits. A deployment or restart interrupts service while the volume moves.

Use `ops/railway/deploy.sh --prepare /unused/context` to create the same private Docker context from the current commit without contacting Railway. The parent directory must exist. Supply the same local image inputs described below. A successful run leaves the new directory in place for `docker build`. Protect the directory and its bundled toolchains.

At boot the supervisor creates a fresh heartbeat credential for its local owner and worker. The worker sends [health reports](../../crates/worker/README.md#worker-health) to loopback. This credential cannot operate on objects. The personal launcher keeps generic job queues disabled and uses the existing verifier routes.

The startup process prepares a private directory on the volume, drops root privileges, and runs [one worker across all pools](../../crates/worker/README.md#sharing-a-worker-across-guest-pools). The launcher sets `REGIONAL_WORKERS=1` to prevent concurrent guest launches on the 512 MB service. Shell and verification requests take turns. Queued work remains cancellable and consumes no guest lease. Allow for queue time in client deadlines. The Docker build forces the Linux seccomp filter before the guest reads any command. It does not require writable cgroups. Memory and CPU are shared at service level. There is no independent kernel memory budget per guest. Limit this setup to trusted personal testing.

## Native verification for Ferry

Leave `REGIONAL_VERIFIERS` unset for a shell-only deployment. To enable checks, set this variable on the runtime to a JSON array of [verification targets](../../docs/project-verification.md). Each target must belong to `owner` and have a unique, dedicated name. Never reuse a source or a previous project's scratch agent. The launcher provisions each tree once, grants the service token access, and maps each pool to its own guest configuration in one shared route plan. Only the original workspace slots go to the shell pool. Each accepted check replaces its scratch tree.

For example, set `REGIONAL_VERIFIERS='[{"tenant":"owner","agent":"checks","profile":"bun"}]'` on the runtime and `REGIONAL_CHECK_AGENTS='{"personal":"checks"}'` on Ferry. Add a separate target for each additional project. Without a profile or cache the build runs in a separate BusyBox pool. A Bun profile supports commands such as `bun test`. Frozen installation also requires a matching `bun_cache` layer in this tenant's artifact database. Provision it with the [cache preparation tool](../prepare_bun_cache.py) before adding the binding.

The following are **local inputs to the deployment script**. Supply them on every image rebuild that needs those profiles, including when only the server changed. The script copies the named, checksum-verified images to the temporary Docker context. It excludes unrelated files, archives and host paths. Images live in the container image, outside the persistent workspace volume.

- Set `REGIONAL_BUN_TOOLS` to a [prepared Bun directory](../../qualification/unkernel/durable-bun.md#reproduce) containing `bun` and `debian.erofs`.
- Set `REGIONAL_CHROMIUM_CONFIG` to the [reviewed browser configuration](../../guests/embedded/README.md#chromium-profile) for a Chromium deployment. Add a target such as `{"tenant":"owner","agent":"screens","profile":"chromium"}` on the runtime. Run the [capture drill](../../docs/project-verification.md#experimental-static-previews) within the target resource limits before setting `REGIONAL_PREVIEW_AGENTS='{"personal":"screens"}'` on Ferry. The browser guest alone is configured for 512 MiB. Leave previews off on a 512 MB service.

For an upgrade, drain pending checks, stage the runtime variable without restarting the old image, then deploy the runtime with its required images. Confirm `/ready`, the reported capabilities, and a check against a known source digest before enabling the matching Ferry mappings. Monitor both memory and volume usage. To disable verification, drain it and remove Ferry's mappings before removing the runtime targets. Existing trees remain on the volume.

Back up the entire volume, including both SQLite databases and any WAL files. Restore them together. Monitor volume usage because unpublished artifacts also occupy space. Never attach the same workspace to two independent owners.

On the first upgrade from a SQLite artifact store without the workspace API, the launcher backs up the idle database pair under `/data/regional/before-workspace-api/` before starting the worker or server. It includes committed WAL pages, checks both copies and preserves them across restarts. This is a rollback copy on the same volume. It cannot recover a lost volume. To revert after a format upgrade, stop both processes, preserve the current data separately, then restore both copies into a clean data directory without stale WAL files before starting the previous image. A rollback discards subsequent writes.

## Volume pressure and offline recovery

Filter service logs for `runtime_volume`. The supervisor samples filesystem counters at startup and every 30 seconds while awake. It logs status changes, hourly healthy reports and five-minute reminders for other states. Each sample reports aggregate used bytes, available bytes and percent used, excluding blocks reserved for root. It never opens a workspace or hashes artifacts.

| Status | Meaning | Operator action |
| --- | --- | --- |
| `ok` | Below 75% used | Keep a recent private backup off the volume. |
| `warning` | 75% to below 90% | Check growth and schedule a maintenance window. |
| `critical` | At least 90% | Pause imports and builds, drain work and recover space. |
| `unknown` | Filesystem counters unavailable | Check the mount and Railway volume metrics. |

These are alerts only. A large upload or an interrupted import can fill the disk between samples. Check provider quotas separately if the mount reports a larger backing filesystem. The 2 GiB artifact quota per workspace exceeds a 500 MB volume, which also holds the authority, SQLite journals and other workspaces.

1. Drain Ferry work, stop every writer and preserve a private copy of the **whole volume**, including any WAL files. Keep the original offline. Use a writable working copy on a host with space for the database pair, a second copy and SQLite vacuum operations. Avoid staging a backup on the pressured volume.
2. Follow the [paired backup and restore guide](../README.md#tree-workspaces) using the working copy's `regional/authority.sqlite` and `regional/artifacts.sqlite`. The same scripts ship under `/app/maintenance/` in the image. Use the inventory for diagnosis only. The snapshot command compacts a separate copy, preserving retained history, fork references and tenant layers. Compare `capturedArtifactBytes` and `compactedArtifactBytes` in its manifest. If the verified replacement still leaves too little headroom, increase storage before switching.
3. Restore the verified pair into a **new** volume under `/data/regional`. Give UID and GID 10001 access to the directory and both private database files. Use the same routing and profile inputs. Start one isolated owner, verify expected heads, files and receipts, then reconnect Ferry. Preserve the original volume for rollback until verification succeeds.
