# Personal Railway deployment

This service runs one trusted user's offline commands in the embedded Unkernel guest. It provides an authenticated HTTP API for `agent/owner/personal`. The Railway image enables the optional `regional-server/personal-dashboard` feature. There is no model account, GitHub grant or interactive terminal in this image. A bearer token grants full access to that workspace. Keep it private.

## Use the linked deployment

Open the service’s HTTPS domain in a browser. In Railway, copy `REGIONAL_TOKEN` from the `runtime` service’s Variables tab and paste it into **Access token**. The dashboard keeps the token in memory until reload or sign-out. Signing out does not cancel an accepted command.

- **Commands** runs one command at a time. Use the button or Ctrl/⌘ + Enter. If a connection drops, refresh and check History before resubmitting.
- **Files** lists paths and previews UTF-8 text up to 4 KiB. Each listing or preview uses a tool run and can advance the workspace generation.
- **History** shows recent commands and results. Selecting a command loads it into the editor. Command lines and output persist on the service, so keep secrets out of commands.

### Command line

From this repository on a computer signed into the linked Railway project, run

```sh
bunx @railway/cli@5.81.1 run --no-local -s runtime -- python3 -B ops/railway/run.py 'pwd && ls -la'
```

Each command starts in `/work`. Files persist between calls. The CLI supplies the generated service domain and token to the local helper. Verify the linked project with `bunx @railway/cli@5.81.1 status` before using it. The public `/ready` endpoint returns HTTP 200 with an empty body when the owner is ready. Agent routes require authentication.

## Deploy

Create or link a Railway project with an empty service named `runtime` in the `production` environment. Attach one persistent volume at `/data`, leave replicas at one, and generate a Railway HTTPS domain. Use the HTTP health check at `/ready` with a 90 second timeout. If the service sleeps, a new request can incur a cold start. Alarms require a running owner, so keep this deployment for on-demand tests. Set these service variables before the first upload.

- `REGIONAL_TOKEN` must be a secret containing 64 random lowercase hexadecimal characters. Generate it once with `openssl rand -hex 32` and store it in Railway's variables. Rotating it requires restarting the deployment.
- `RAILWAY_DOCKERFILE_PATH` selects `ops/railway/Dockerfile`.

Run `ops/railway/deploy.sh` from the repository to upload only the committed source and lockfiles used in the Docker build. This does not push a branch to GitHub. The container listens on Railway's assigned port, checks the embedded guest before opening the listener, and stops if the API or worker exits. A deployment or restart interrupts service while the volume moves.

The startup process prepares a private directory on the volume, drops root privileges, and runs one worker. The Docker build forces the Linux seccomp filter before the guest reads any command. It does not require writable cgroups. Memory and CPU are shared at service level. There is no independent kernel memory budget per guest. Limit this setup to trusted personal testing.

Back up the entire volume, including both SQLite databases and any WAL files. Restore them together. Monitor volume usage because unpublished artifacts also occupy space. Never attach the same workspace to two independent owners.
