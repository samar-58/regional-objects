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
- `RAILWAY_DOCKERFILE_PATH` selects `ops/railway/Dockerfile`.

Run `ops/railway/deploy.sh` from the repository to upload only the committed source and lockfiles used in the Docker build. This does not push a branch to GitHub. The container listens on Railway's assigned port, checks the embedded guest before opening the listener, and stops if the API or worker exits. A deployment or restart interrupts service while the volume moves.

The startup process prepares a private directory on the volume, drops root privileges, and runs one worker. The Docker build forces the Linux seccomp filter before the guest reads any command. It does not require writable cgroups. Memory and CPU are shared at service level. There is no independent kernel memory budget per guest. Limit this setup to trusted personal testing.

Back up the entire volume, including both SQLite databases and any WAL files. Restore them together. Monitor volume usage because unpublished artifacts also occupy space. Never attach the same workspace to two independent owners.

On the first upgrade from a SQLite artifact store without the workspace API, the launcher backs up the idle database pair under `/data/regional/before-workspace-api/` before starting the worker or server. It includes committed WAL pages, checks both copies and preserves them across restarts. This is a rollback copy on the same volume. It cannot recover a lost volume. To revert after a format upgrade, stop both processes, preserve the current data separately, then restore both copies into a clean data directory without stale WAL files before starting the previous image. A rollback discards subsequent writes.
