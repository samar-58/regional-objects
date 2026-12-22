# Browser verification on a Linux VM

**On hold.** Resume planning for Ferry after the [open-source runtime release](computer-roadmap.md). The existing static preview API remains available.

**Implementation proposal · 16 December 2026 · baseline `b7dc422`.** The [existing preview API](project-verification.md#experimental-static-previews) is available today. The v2 profile, examples and budgets below are proposed.

Run a dedicated Regional Objects browser worker on the VM. Give each attempt a fresh Linux sandbox running native Chromium and a pinned Playwright harness. Keep builds in the existing offline build pool. The owner should certify a specific build, set of interactions and collection of screenshots. Ferry can then show **which step failed, on which screen, and whether the result still applies to this edit**.

The first release should prove one complete repair cycle. Build the [React checklist](../qualification/unkernel/fixtures/react/app.jsx), wait for six tasks, select **Open**, toggle **Check mobile layout** and verify that two open tasks remain. Detect a layout defect confined to the phone, save the evidence, repair the source, rebuild and repeat. Restart the client between submission and completion. Both reports must still point to their own images.

## What to keep and what to change

The [owner](../crates/server/src/workspace/verify.rs) already verifies a passing upstream build, forks its static subtree and rechecks the original project digest. The [current harness](../profiles/chromium/preview.mjs) serves assets offline over private Chromium DevTools Protocol pipes. The [Rust reader](../crates/verification/src/browser.rs) decodes three PNGs and verifies their dimensions and SHA-256. Preserve these guarantees and keep `chromium-v1` readable.

Three gaps determine the design.

1. **A valid image can show an empty app.** The [server test](../crates/server/src/tests.rs) accepts correctly sized solid PNGs. The current harness waits for load and fonts, measures layout before it finishes animations, and uses desktop input even at 375 pixels. The [React drill](../qualification/unkernel/react-verification.md) adds an app-specific title and pixel check outside the runtime. Move readiness, interaction results and capture validation into the contract.
2. **Placement alone cannot guarantee the browser.** Today [job claims](../crates/agent/src/offline.rs) check the requested profile, optional image and queue deadline on the first attempt. A verifier records build provenance but lacks those initial claim constraints. Reuse the durable job controls for browser verification.
3. **The existing timings describe a different environment.** The two React previews took 24.66 and 21.59 seconds end to end on macOS arm64. [Importing Playwright inside the emulated guest](../guests/embedded/README.md#local-browser-image) consumed about 24 CPU seconds in one experiment. Native Playwright gives us accessible locators, actionability checks and tracing without that emulation path. Measure it on Linux before committing to a latency target.

## VM and trust boundaries

Start on one operator-controlled Linux VM with systemd, delegated cgroup v2 controllers and unprivileged user namespaces. No nested virtualization or hosting-provider service is required. Provision versioned services under `ops/vm/` independently of the Railway launcher.

| Component | Responsibility |
| --- | --- |
| Owner and storage | One fenced HTTP owner, authenticated ingress, persistent SQLite authority and artifact databases on a data volume. Keep the [paired backup and restore procedure](portable-storage.md). |
| Build worker | Existing reviewed Bun or other build profile. Install, test and build in a disposable fork. Publish the exact output digest. Release the build slot before browser execution. |
| Browser worker | Separate service identity, exact route, one initial slot. The trusted Rust supervisor reads verified assets, enforces budgets, validates framed harness output and stages evidence. Keep owner RPC private. |
| Per-attempt sandbox | A rootless OCI runtime launches a fixed, read-only image containing Node, Playwright, its matching Chromium revision, fonts and the harness. One browser per attempt, one fresh context per scenario and device. Destroy the entire sandbox before publishing. |

Use an unprivileged UID, private user, mount, PID, IPC and network namespaces, no external interface, no capabilities, no-new-privileges, a reviewed seccomp profile and bounded tmpfs for the profile, temporary files and shared memory. Enable Chromium's own sandbox explicitly with `chromiumSandbox: true`. Keep the existing guest-only `--no-sandbox` launcher inside Unkernel. Its host seccomp filter also prevents native browser subprocesses, so give the native executor its own tested policy.

The sandbox receives no host checkout, database, runtime socket, inherited secrets, cloud credentials, public debug port or host network. Use a private bounded pipe for the plan, asset reads and evidence. The worker resolves reads against **only the selected immutable subtree**. It chooses all output paths. Page scripts have no file-writing or driver bindings. Run a startup probe for the image digest, browser sandbox, egress denial, capture and complete teardown. A failed probe disables the capability. Never retry on a different executor.

Treat the worker as trusted and the rendered app as untrusted. The existing private worker credential is broad. Keep the initial deployment within one trust boundary. Require scoped worker credentials and separate isolation qualification before offering this to mutually untrusted tenants.

In [worker routing](../crates/worker/src/routing.rs), represent the native browser as a separate executor alongside the embedded guest. Charge its full cgroup memory reservation to [admission](../crates/worker/src/schedule.rs). Reuse the [Linux supervisor's](../crates/worker/src/linux.rs) controller checks and empty-group checks, and separate the embedded-only launch flags. Keep browser dependencies out of the core runtime and generic shell images.

## Proposed client contract

Extend the [verification adapter](../crates/verification/src/lib.rs) with an explicit `browser` variant. Preserve the current `preview` request, report and limits. Keep Chromium out of [generic command queues](../crates/jobs/src/lib.rs).

Use a private destination such as `browser.screens`, provisioned empty and bound to `chromium-native` plus an exact deployment fingerprint. Follow the existing `job.*` naming pattern. Only verification handlers may resolve this namespace, even after a target is removed. Cover grants, discovery, routing, worker heartbeats and internal operations. Deny ordinary agent events, tools, workspace reads, mutations, forks and job submission against it.

Under `/v1/agent/browser.screens/workspace`, expose the following operations.

| Operation | Behavior |
| --- | --- |
| `GET /verify-capabilities?source=project&head=P` | Before building, check grants and the source digest. Return supported schema, devices, actions, limits, image pin, durable occupancy and [pinned worker health](../crates/server/src/health.rs). Distinguish available, busy, unavailable and unknown. Preserve `worker_available`. Heartbeats cannot reserve capacity. |
| `GET /verify-capabilities?source=checks&build_id=B` | After building, resolve that run's exact retained output `H`, even after client restart and build scratch reuse. Return original project pin, scratch base `D` and generation `G`. If the caller supplies `head`, require it to equal `H`. |
| `POST /verify?id=V&source=checks&head=H&base=D&generation=G` | Admit the exact build output `H` into the scratch destination at `D,G`. Return run identity, plan hash, original project pin, build identity and queue deadline. |
| `GET /verify?id=V` | Resume by ID. Return status, attempt, deadlines, execution identity, freshness, outcome and the path and digest of the retained manifest. |
| `GET /verify-files?id=V&path=…` | Resolve a listed file against that run's committed output only. Support byte ranges. Include the root, length and digest. |
| `DELETE /verify?id=V` | Cancel through the existing ledger. Repeated cancellation returns the current state. A completed run keeps its result. |

Example body for the checklist fixture, using `B` as the build run ID.

```json
{
  "browser": {
    "version": 2,
    "build_id": "B",
    "directory": "dist",
    "devices": ["phone", "tablet", "desktop"],
    "scenarios": [{
      "id": "filter-and-toggle",
      "path": "/",
      "ready": { "role": "heading", "name": "Release checklist" },
      "steps": [
        { "expectCount": { "role": "listitem", "value": 6 } },
        { "capture": "initial" },
        { "activate": { "role": "button", "name": "Open" } },
        { "expectCount": { "role": "listitem", "value": 3 } },
        { "activate": { "role": "checkbox", "name": "Check mobile layout" } },
        { "expectCount": { "role": "listitem", "value": 2 } },
        { "expectTitle": "Release checklist - 4 of 6 done" },
        { "capture": "updated" }
      ]
    }]
  }
}
```

Keep the existing 8 KiB request bound. Require a nonempty set of distinct devices and one or two scenarios, each with up to 16 steps and one or two capture points. Require unique IDs, explicit readiness and a final capture after the last action and its assertion. A render-only scenario still needs a visible ready target and a final capture. Return the exact coverage in the report. Ferry must require all three devices before labeling a run a full responsive check.

Support role and exact accessible name or test ID, activation, fill with synthetic data, keyboard input, visible text, visible count, title and same-origin path assertions. Reject arbitrary scripts, shell commands, raw protocol calls, credentials, arbitrary URLs and image overrides. Use a closed schema with bounded strings and enums.

Return 400 for malformed input, 422 for unsupported capabilities, 409 for stale pins or conflicting IDs, retryable 409 for an occupied destination, and 410 for known evictions. Return 404 for an unknown run.

## Admission, recovery and publication

1. **Resolve identity before checking mutable state.** Require tenant authorization for the verifier, build and original project on build preflight, submission, replay, report, artifact read and cancellation. Persist a stable request fingerprint over normalized client fields including pins and ordered steps. On an exact retry, return the recorded run even if the project or scratch has advanced. Conflicting reuse fails. Never reuse an archived ID.
2. **Pin the handoff.** Resolve the build receipt, completed run, matching attempt base and exact retained `offline.output`. Require a successful non-browser verification and a current original project digest. Check the build's actual execution fingerprint against the operator's approved build images. Use the requested build ID and output digest together. The current [v1 reader](../crates/server/src/workspace/verify.rs) drops normal build outputs after scratch reuse. Add a v2 resolver shared by preflight and admission that accepts retained outputs across reuse. Never substitute the latest root. Fork only a named static directory such as `dist`, `out`, `build` or `public`. Reject symlinks, reserved evidence paths and missing assets at their point of use.
3. **Publish one typed intent.** Stage immutable bytes outside the owner transaction. Atomically compare the scratch base and generation, install the fork, persist the typed plan, grant, provenance and queue alarm, and issue the receipt. Hash the resolved plan including defaults, device definitions, static root and policy version. Keep the deployment fingerprint separate from the client fingerprint. Bind it to the image, architecture, browser, harness, fonts, launch flags, sandbox and resource policy. Send the plan as data through the claim and pipe. Never squeeze it into the 4 KiB shell command.
4. **Claim and fence.** Share the [queue grant and alarms](../crates/agent/src/jobs.rs) with [offline attempts](../crates/agent/src/offline.rs). Require the selected profile and exact fingerprint at the owner on first claim and retry. Update [internal clock checks](../crates/server/src/internal.rs), the [driver](../crates/driver/src/lib.rs) and worker selection together. A mismatched worker cannot consume or cancel the run. Only a fresh claim followed by a live attempt check can start a browser. Pass a typed browser operation to the executor. A generic shell must reject it.
5. **Complete once.** Stage a separate evidence-only tree. Extend [tree result publication](../crates/agent/src/tree.rs) to preserve a bounded structured outcome and evidence digest. Check active run, live lease, attempt, plan, image and input root including generation. Commit the result and tree together. Cancellation, expiry and superseded attempts fence delayed results. A lost response is resolved by receipt. One ambiguous worker loss permits one fresh attempt on the same pins, with a new bounded queue wait. A second loss ends the run. Never rerun a failed assertion to make it green.

Keep one outstanding run per destination. Add capacity through independent destinations and measured worker slots. The current scheduler limits each process to one active turn per tenant. Expose queue wait separately from execution. A durable multi-item waiting list can be shared with jobs later.

## What the browser must prove

Run the following sequence for every requested scenario and device, sequentially within the attempt. A context retains state between steps and shares nothing with the next case.

1. **Set the environment.** Start with 375 × 800 phone, 768 × 800 tablet and 1280 × 800 desktop profiles at device scale factor 1. Enable mobile viewport behavior, touch and a matching user agent for phone and tablet. Use mouse and keyboard on desktop. Record the actual CSS viewport and input mode so a missing mobile viewport declaration is detectable. Fix locale, time zone, color scheme, fonts, reduced motion and rendering backend. Describe these as Chromium emulation.
2. **Install interception before navigation.** Fulfill same-origin static GET and HEAD requests at `https://preview.invalid` with correct MIME types and statuses. Normalize and validate paths once at the worker boundary. Reject traversal, encoded separators, links and non-regular files. Permit an explicit SPA fallback only for declared document routes. A missing script or stylesheet must remain a 404. Block external requests, sockets, service workers, downloads and unexpected pages. Capture failed requests, uncaught exceptions, console errors, dialogs, crashes and unexpected navigations throughout the case. Bound requests, bytes, pending messages and target counts.
3. **Wait for the app.** Require a successful main document on the expected route, the visible ready locator and the declared assertions. Use retrying locator assertions with per-step deadlines capped by the remaining run budget. An empty root, a spinner that never resolves, an ambiguous control or an obscured click target fails the case. Avoid fixed sleeps and network-idle heuristics.
4. **Exercise real controls.** Use Playwright's actionability checks and input events. Use tap on touch profiles and click on desktop. Record each step's expected and observed result, route and duration. Keep collecting checkpoints after layout, console and asset errors. If navigation or a step blocks progress, attempt a diagnostic screenshot, mark dependent steps as skipped and continue independent cases within budget.
5. **Measure what gets captured.** At each checkpoint, settle fonts and visible image decoding, suppress caret and animation noise, and require stable geometry across successive animation frames. Use an isolated utility world for measurements. Recheck the route and layout after capture, retry once if they moved, then report instability. Detect page overflow, clipped readable text, broken images and inaccessible action targets. Report the responsible element, bounding box, CSS-pixel excess and a short text sample. Distinguish an intentional scroll container from page overflow. Test ellipsis, hidden text, fixed overlays, open shadow roots and frames explicitly. Report unsupported inspection coverage.

### Evidence and verdict

The worker writes a versioned manifest with the original project and head, build ID and digest, selected subtree, request and plan hashes, browser run, attempt, deployment fingerprint, final URLs, device settings, step outcomes, measurements and per-file lengths and SHA-256. Record failures even if the page subsequently clears its console. Preserve total counts and truncation flags independently of sampled messages.

The owner validates the exact expected set of scenarios, devices, steps and checkpoints against the admitted plan. Reject unknown versions, duplicates, swapped captures, invalid paths, inconsistent outcomes and mismatched pins. Recompute assertions from the recorded observations. Decode each PNG fully under memory and dimension limits and verify its hash. Use application assertions for meaningful content. Keep fixture-specific color thresholds in qualification.

- A pass requires every planned observation and image. Fail on empty or uniform captures, failed assertions, uncaught exceptions, console errors, blocked or failed app requests, unexpected navigation, unstable layout, page overflow or confirmed clipping. Treat ambiguous truncation heuristics as warnings with element details. Required checks with unsupported coverage prevent a pass.
- A valid failure report can contain skipped steps and checkpoints tied to an earlier blocking failure. Record the diagnostic image or why it was unavailable. Preserve the first actionable failure. Unexplained omissions invalidate the evidence. Cancellation and lost attempts never publish partial results.

Keep the 4 KiB inline summary. Start with a 256 KiB manifest, 1 MiB structured diagnostic log, up to twelve 4 MiB PNGs and an optional failure trace capped at 6 MiB. Set a 56 MiB total cap and stream large files separately from the input tree. This fits the [workspace file and resident limits](../crates/workspace/src/lib.rs) with separate bounded readers. Refuse incomplete mandatory evidence. Make traces opt-in because they can contain page data. Redact sensitive fields, query values and input values from logs, restrict downloads to authorized clients and exclude page content from metrics.

Validate once per immutable publication outside the owner transaction. Cache only bounded validation summaries by tenant, destination, output digest, plan, attempt and validator version. Revalidate on a cold cache. Recheck permission, retention and source freshness on every read. A missing or corrupt file fails verification. Preserve the current bounded history model and export required evidence before eviction. Account for the [per-object quota and unreachable stages](workspace-api.md#github-import-and-recovery) before admission.

| Client signal | Meaning |
| --- | --- |
| `status` | Queued, running, completed, cancelled or expired. An elapsed queue deadline is distinct from an evicted report. |
| `outcome` | Passed, app failure, infrastructure failure or unsupported. Attach a stable reason such as `assertion_failed`, `layout_overflow`, `resource_limit`, `browser_crash` or `invalid_evidence`. Exit 125 alone cannot diagnose missing support. |
| `source_current` | The original project digest still matches. Scratch reuse cannot change this value. |
| `ok` | True only for a completed, successful execution with all required checks passed, fully validated retained evidence and a current source. An old successful execution can remain inspectable with `ok: false`. |

Add `client.verifier(name)` to the [TypeScript SDK](../sdk/typescript/src/index.ts) with capabilities, prepare, submit, resume, wait, cancel and verified artifact download. Persist both run IDs, the complete request and expected pins before sending. Validate the manifest and bytes before showing images. Give Ferry the first failed step, device, observation and image reference. A repair creates new build and browser IDs. Recheck the source digest when displaying or publishing a saved pass and use a conditional write for any resulting edit.

## Initial VM experiment

Try 4 vCPUs, 8 GiB RAM and a persistent SSD. Start with one build slot and one browser slot in separate service cgroups. Reserve 2 vCPUs, 2 GiB, 256 tasks and zero swap for the browser attempt, including its helper processes and tmpfs. Count a private 256 MiB shared-memory mount inside that budget. Keep headroom for the owner, build, supervisors and file cache. These are starting values to test.

Use one versioned browser policy across the owner, driver, supervisor and harness. Keep the existing guest's 25-second command, 30-second supervisor and 35-second lease unchanged.

| Proposed deadline | Action |
| --- | --- |
| 60 s waiting for a claim | Expire an unclaimed run via a durable alarm. A replacement gets its own wait alarm. |
| 45 s for the harness | Bound launch, navigation, readiness, actions and capture together. Cap any single wait at 5 s. |
| 55 s from claim | An independent local watchdog terminates the entire attempt cgroup, even if an owner RPC hangs. |
| 70 s from claim | Finish validation, staging and teardown. A separate supervisor checks that the cgroup is empty. |
| 80 s from claim | Stop publication attempts. Bound RPC time by the remaining budget. Resolve ambiguous writes by receipt. |
| 90 s from claim | Owner lease expires. Require a fresh attempt for any further work. Reject late publication even with delayed alarm delivery. |

Check remaining lease time before launch. Use owner time for durable decisions and monotonic time locally. Preserve receipt replay across clock changes. Separate the watchdog from the [driver's synchronous status checks](../crates/driver/src/lib.rs). On cancel or service shutdown, fence publication and kill all descendants. On worker death, systemd must reap the service's children and startup must reconcile abandoned cgroups and temporary data before advertising a slot.

## Delivery order and release gates

| Change | Acceptance test |
| --- | --- |
| 1. Prove native execution on the VM. Add an image recipe, sandbox launcher and harness under `profiles/browser-v2/` and `ops/vm/`. | Run the checklist against a fixed tree without owner credentials. Verify browser sandboxing, no outbound connectivity or host reads, no leaked profile state, denial when isolation is unavailable and zero idle browser processes. Record cold and warm resource use. |
| 2. Add the schema and validator in [regional-verification](../crates/verification/src/lib.rs). | Contract tests reject blank, swapped, malformed, oversized, duplicated, stale and incomplete evidence, including a zero exit with missing steps. Keep v1 fixtures passing. |
| 3. Wire typed admission, grants, alarms, worker selection and publication. | Race submissions, disconnect after admission, try a wrong first worker, expire both waits, cancel while running, lose the worker during capture and after staging, deliver a delayed result during retry and restart the owner. Prove one committed result and unchanged source on SQLite and the replicated log. |
| 4. Add the SDK and Ferry drill under `qualification/browser/`. | Delay the [first React render](../qualification/unkernel/fixtures/react/main.jsx) until after load. Inject phone-only overflow, clipping, a console error and a blocked image, then repair. Check the six screenshots per run, counts 6 → 3 → 2, title, reset state, correct device diagnostics and retained failed evidence. Reuse the build before submission, reuse the verifier after completion, revoke access and edit the original source. None can produce a pass for the wrong revision. |
| 5. Qualify the target VM and rehearse rollback. | Extend the [Linux cgroup probes](../qualification/unkernel/linux-toolchains.md) and [recovery drill](../qualification/unkernel/jobs-recovery.md). Inject CPU, memory, PID, disk and evidence-limit failures. Verify cleanup, cancellation, restart, backup and restore with no lost pins. |

For the first canary, run at least 30 cold and 100 warm checklist checks, then an eight-hour mixed build and browser soak with the proposed slot counts. Include known failures. Record host, kernel, architecture and image digests alongside queue, startup, navigation, action, capture and publication timings, peak cgroup memory, CPU throttling, tasks, artifact growth and cancellation latency. Require zero false passes, wrong-root reads, duplicate publications, cross-run state or surviving children. Target p95 under 30 seconds from claim to publication for the healthy checklist, p95 under two seconds to reap after cancellation and at least 25% measured memory headroom. Tune or reduce concurrency and repeat before raising capacity. Publish measured results separately.

Upgrade readers, backup tools and owners before workers. Raise the storage format floor on first v2 admission, using the next available version after [format 11](../crates/agent/src/lib.rs). Update the [snapshot scanner](../ops/workspace_snapshot.py), which currently rejects newer versions. Restore a compacted pair and revalidate an old browser report and its images. Reject unknown evidence kinds explicitly.

Enable one dedicated target behind an operator flag after qualification. To roll back, stop new admissions, drain or cancel, retain compatible readers and artifacts, then remove the route. Re-enable v1 only for clients explicitly requesting v1. Never reinterpret an admitted v2 check.

### Further coverage

After the static and interactive release, add approved visual baselines keyed by device, checkpoint and environment, with diff images and explicit review for baseline changes. Add keyboard and accessibility checks with versioned rules. For server-rendered apps, launch a separate disposable app process in its own sandbox with an isolated per-attempt network shared only with the browser. Require a bounded readiness probe, local fixtures, no external egress and teardown of both processes. Grant this as a distinct capability. Live external services and authenticated side effects require a separate recovery policy.
