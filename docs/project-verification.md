# Native project verification

Ferry can check a pinned project without sending the source to a build provider. One [workspace request](workspace-api.md) replaces a dedicated verification agent's tree with a writable fork and queues one offline command. The owner commits both changes in one turn. Installation, tests and builds run inside the worker's disposable Linux guest. Only the verification agent receives the edits, including edits made before a nonzero exit.

## Client contract

Use the same tenant bearer credential with `external_tools: true` and grants for both agents. In this example the user's source agent is `project` and the dedicated scratch agent is `checks`.

1. Read `GET /v1/agent/project/workspace` and `GET /v1/agent/checks/workspace`. Save the source digest as `head`, the scratch digest as `base` and the scratch generation as `generation`. Review any archive import skips before claiming full project coverage.
2. Persist a new unique check ID before sending the request. A UUID fits the 64-character limit. This is also the scratch run ID. Never reuse it for a different check.
3. Send the following request with the captured values. Use `&&` to stop on the first failed stage. The guest receives one shell command and reports its exit code and combined bounded output.

```http
POST /v1/agent/checks/workspace/verify?id=check-1&source=project&head=<source-digest>&base=<scratch-digest>&generation=<scratch-generation>
Content-Type: application/json
Authorization: Bearer <tenant-token>

{"install":"bun-frozen","command":"bun test && bun build main.js --target=bun --outfile=dist/app.js"}
```

`install` is required. Use `none` to run only the supplied command, such as a BusyBox check. Use `bun-frozen` for a registered Bun dependency cache. The server checks the exact bytes of `package.json` and `bun.lock` and refuses existing root entries named `node_modules`, `.bun-cache`, `.npmrc` or `bunfig.toml`. It attaches the pinned layer only to the fork. Bun installs with a frozen lock, copyfile backend and lifecycle scripts disabled. A failed install stops the command. The guest has no external network. Treat project code, including tests, as executable input.

A 200 response with `accepted: true` means queued. `workspace` is the scratch input after the fork, including any cache. `verification` records the run ID, source name and original source digest. A stale head, stale destination generation or busy destination returns 409. Missing or unsupported install capabilities return 422 with `unsupported_verification`. Show this as unsupported. Do not silently skip the check or dispatch elsewhere.

4. Poll `GET /v1/agent/checks/workspace/verify?id=check-1` with backoff. The response below is illustrative.

```json
{
  "verification": {"source":"project","head":"<source-digest>","run_id":"check-1"},
  "status":"completed",
  "source_current":true,
  "ok":true,
  "result":{"ok":true,"exit_code":0,"text":"4 pass\n0 fail\n"},
  "output":{"digest":"<build-digest>","generation":2}
}
```

- Wait while the call is `pending` or `started`. An absent matching worker can leave a run pending. To stop it, send the normal `cancel` event with the run ID to `/v1/agent/checks/events`.
- Require top-level `ok: true` and the expected ID and head. A completed command can have a nonzero exit. An exit of zero for a stale source still gives `ok: false`. Recheck the digest when publishing or displaying a saved pass. Source reads and the destination transaction are separate.
- If the check passed and `output` is present, read artifacts on the scratch agent, e.g. `GET /v1/agent/checks/workspace/files?path=dist%2Fapp.js&head=<build-digest>`. Collect them before reusing the agent. A report omits the output root by returning `null` after the destination advances. Never substitute the latest files. A failed check may also have a diagnostic tree.
- If submission times out, query the report and `GET /v1/agent/checks/workspace/receipts?id=check-1`. A retry of the original POST may return 409 after admission. Verify the receipt matches the intended operation. A missing receipt can still mean in flight. Keep the original request and ID for retries. Save completed reports in the client. The agent retains 32 recent runs and the owner has bounded receipt retention. Expired reports may return 410 or 404.

## Capability discovery

Use the same two grants and pinned source digest for a read-only preflight.

```http
GET /v1/agent/checks/workspace/verify-capabilities?source=project&head=<source-digest>
```

The response describes the operator's configured profile, eligible install modes, cache mismatch reason, preview support and limits. An unconfigured verifier returns 422. A changed head returns 409. An omitted profile with a Bun cache implies Bun. An omitted profile without a cache reports a null profile and allows commands with `install: none`. Set `profile` to `node`, `python` or `bun` to identify a routed toolchain. Keep the worker routes consistent with the owner configuration. The owner uses [worker heartbeats](../crates/worker/README.md#worker-health) when enabled. A null `worker_available` means no matching worker has reported. True includes busy workers. False means the observed workers for the route and profile are paused or their reports expired. Check the result of the actual run even when a worker is available. A cache match checks the source bytes and reserved paths. Admission still has to mount the verified layer.

## Experimental static previews

The [Linux VM implementation plan](browser-verification-plan.md) proposes a dedicated browser worker for interactive checks. The instructions below cover the existing offline Chromium profile.

Keep this capability disabled until the [Chromium guest](../guests/embedded/README.md#chromium-profile) passes a capture drill on the target deployment. The default configuration rejects preview requests with HTTP 422. A browser image is a separate operator-reviewed deployment input. The [capture script](../profiles/chromium/preview.mjs) runs only inside the offline guest.

1. Initialize a third scratch agent, for example `screens`. Grant access to the project, build and preview agents. Route `screens` to the dedicated Chromium pool. Add `{"tenant":"acme","agent":"screens","profile":"chromium"}` to `REGIONAL_VERIFIERS`. This verification target accepts only preview requests.
2. Complete a build and require a current passing report. Use its exact output digest as the preview head. Capture the preview agent's current digest and generation. Persist a new run ID and the original build ID before submitting.
3. Submit the preview before reusing the build agent.

```http
POST /v1/agent/screens/workspace/verify?id=view-1&source=checks&head=<build-digest>&base=<screens-digest>&generation=<screens-generation>
Content-Type: application/json

{"preview":{"build_id":"check-1","directory":"dist","path":"/"}}
```

The owner checks the upstream report and forks only the selected static directory (`dist`, `out`, `build` or `public`). Selecting `.` includes the entire build tree. The admission workspace digest identifies the selected subtree. The verification head identifies the full build. Intercepted requests serve assets from that subtree. The page path must start with one slash. Reserve `.regional-preview` inside the selected directory. Symlinks and external requests cannot supply assets.

4. Poll `GET /v1/agent/screens/workspace/verify?id=view-1`. Verify the new run ID and build digest. Match `verification.evidence` to the original project, digest and build run. Check both top-level `ok` and `source_current`. A change to the project invalidates the preview even when the build agent still holds the same output.
5. On completion, `preview.pages` contains the title, overflow in CSS pixels, clipped text samples, errors, PNG path and SHA-256 for each of 375, 768 and 1280 pixels. Each viewport is 800 pixels tall. Fetch each image through the preview agent's workspace files endpoint with the report's exact `output.digest`. Verify its checksum. Persist the report and images together before bounded history expires. Preview output roots remain readable across reuse while the run, receipt and root are retained.

Any recorded browser error, overflow or clipped text fails the check. A launch failure or missing capture also prevents a pass. Check `preview.error`, `preview.unsupported` and the bounded command log. Use the normal cancel event against the preview agent for a pending or started capture. Never retry via a different executor.

The Chromium command has a 25-second limit inside a 30-second supervisor deadline and a 35-second claim lease. The guest also has a 30-second CPU budget across all threads. An explicit CPU exhaustion signal returns exit 125 and discards private writes. CPU rendering disables WebGL. Capture files are capped at 4 MiB each and the report at 64 KiB. Run the [browser qualification drill](../qualification/unkernel/browser_verification.py) with the JSON saved from the image packer and the release binaries. Use a trusted local machine. The drill creates temporary storage and loopback-only services.

```sh
python3 -B qualification/unkernel/browser_verification.py /path/to/profile.json --backend sqlite
python3 -B qualification/unkernel/browser_verification.py /path/to/profile.json --backend log
```

## Operator setup

Use a trusted, single-tenant deployment for this first release. Upgrade owners before enabling the endpoint. [Configure workspace storage](workspace-api.md#enable-and-upgrade) for owner and workers. Prepare a separate scratch agent with `regional-worker import-workspace agent/acme/checks` once. **Every accepted check replaces that agent's working tree.** Never register a user's project as a verifier. Use a dedicated scratch agent per project or trust boundary. Its files, history, receipts and storage quota persist across checks. A fork includes all source files, so keep credentials and sensitive materials outside the source workspace.

Set `REGIONAL_VERIFIERS` on the owner to a JSON array of designated destinations. The default is empty. For checks without installation, use `[{"tenant":"acme","agent":"checks"}]`. Use [worker routing](../crates/worker/README.md#shared-queue-routing) to assign the agent to the intended embedded profile. Routes and grants must match across the deployment. The server does not probe live worker availability.

For a frozen install use the [Bun 1.3.1 profile](../qualification/unkernel/durable-bun.md#reproduce) and a trusted preparation machine with the matching worker and artifact store. Place reviewed, integrity-pinned npm archives in a local directory as `name-version.tgz`. With `REGIONAL_GUEST_CONFIG` pointing to the authorized worker configuration, run from the repository root.

```sh
python3 -B ops/prepare_bun_cache.py /path/to/project /path/to/archives \
  --tenant acme --agent checks
```

The [preparation tool](../ops/prepare_bun_cache.py) reads existing archives, checks their SHA-512 integrity and package identities, and invokes the worker's `import-layer`. It never executes package scripts or downloads dependencies. Review its printed JSON, merge the entry into `REGIONAL_VERIFIERS` and restart the owner. Each destination accepts one cache binding. Review and repeat preparation after a manifest or lock change. Existing queued checks keep their original inputs.

The helper supports a single-project Bun v1 text lock with scoped and unscoped npm packages, including multiple pinned versions. Supply reviewed archives as `name-version.tgz` or `@scope/name-version.tgz`. Preparation is bounded to 256 lock entries, 8 MiB per file and 64 MiB across expanded tar streams. Required peers must resolve to compatible, unshadowed versions declared at the root. Aliases, workspaces, links, native modules, optional peers and dependencies, platform tags and lifecycle-dependent installs remain unsupported. The [single-package drill](../qualification/unkernel/verification.md) and [React DOM drill](../qualification/unkernel/react-verification.md) cover pure JavaScript builds on SQLite and the replicated log.

The request body is limited to 8 KiB. The command including the install prefix and the result text each have a 4 KiB limit. Installation and the command share the 20-second guest deadline. Use a client timeout and cancellation policy. Ordinary build profiles cannot render pages or take screenshots. Long builds and registry downloads remain unsupported. Removing the verifier setting stops new submissions. Drain or cancel existing runs before removing their worker profiles. No storage version change is required.

## Ferry integration feedback

On 13 December 2026, Ferry exercised the SQLite owner and embedded worker at `cfe74c5`. The client checked fork isolation after successful and failed writes, saved the pinned output before reusing the verifier, detected a source edit, cancelled a pending run and recovered a separate run after restarting both services. The prepared Bun fixture passed four tests and produced the [reference bundle](../qualification/unkernel/verification.md#evidence). The owner rejected a changed lockfile before admission.

Ferry requested browser verification, broader dependency support and a way to check capabilities before submitting work. Subsequent local checks covered part of each request.

- **Browser verification.** The [14 December Ferry integration](../qualification/unkernel/verification.md#ferry-integration--14-december-2026) checked screenshots at 375, 768 and 1280 CSS pixels. Ferry detected mobile overflow, clipped text and a console error, recovered the repaired preview after restart and retained both sets of images. A source edit invalidated the pass. [Static previews](#experimental-static-previews) remain opt-in.
- **Dependency coverage.** The [15 December React DOM drill](../qualification/unkernel/react-verification.md) built and rendered a project with two pinned versions of a scoped package. Bun workspaces and platform-specific native build dependencies remain unsupported.
- **Capability discovery and limits.** The [preflight](#capability-discovery) reports the configured profile, install modes, cache compatibility, preview support and budgets. A busy worker can still report `worker_available: true`. A null value leaves availability unknown. Ferry still needs queue visibility, a longer build deadline and retrievable logs beyond the current 20-second and 4 KiB limits.

A useful next acceptance test would combine the scoped dependency fixture with an intentional overflow at one width. Check that the original screenshots remain readable after a repair, that the repaired build passes at all widths and that a cancellation or source edit prevents a current pass for the wrong revision.
