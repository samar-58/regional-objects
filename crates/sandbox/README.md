# Daytona execution contract

The optional blocking Rust adapter talks directly to the Daytona control plane and toolbox. Deployment code constructs a tenant allowlist with a scoped bearer token, HTTPS API prefix, HTTPS toolbox proxy prefix, trusted snapshot and target per tenant. Use stable configuration through reconciliation. Only trusted deployment code may construct executions from storage. An empty allowlist disables all execution. The toolbox prefix is pinned by the operator. The provider issues a sandbox ID, appended to that prefix as in the Daytona SDK. No host processes, ambient proxy settings, host filesystem or host environment enter the sandbox.

## Driver integration

1. Construct `Daytona::new(HashMap<String, Deployment>)`. Use a blocking worker. Call `plan(tenant)` and durably persist the serializable `Execution { tenant, name }` before sending any request. Name is also the session ID. Admit one dispatcher per execution via durable compare-and-set. Enforce deployment concurrency and spend quotas there.
2. Mark allocation attempted, then call `allocate(&execution)` once. Poll `prepare(&execution)` only while it returns `Ok(None)`. Apply a provisioning deadline. An ambiguous allocation or session-create response requires reconciliation and cleanup. A 404 immediately after a lost create reply can precede eventual allocation. Retain that cleanup record through the provider TTL.
3. `prepare` returns `Ok(Some(Prepared))` once it has verified ownership, private preview and network blocking and created the exclusive session. Persist `prepared.sandbox_id()` and a durable dispatch-attempt marker before `submit(prepared, command)`. Submit consumes the permit. Persist the returned command ID. After a crash or *any* submit error, never prepare or submit again for that execution.
4. Poll `lookup(&execution)` for `Outcome::Running(command_id)`, `Finished { command_id, exit_code }` or `Unknown`. One command in this exclusively allocated session recovers even a lost command ID. Zero or multiple commands, a missing sandbox/session or a lookup failure leave execution uncertain. Preserve that status after expiry or cancellation. Fetch `logs(&execution, command_id)` before cleanup. Output is raw provider log bytes (text or JSON), independently limited to 32 KiB. Oversize logs return `Error::TooLarge`. Control responses are limited to 64 KiB, commands to 16 KiB and each HTTP request to ten seconds.
5. For cancellation, deadline expiry, normal completion and startup orphan recovery, scan the durable execution records and call `cleanup(&execution)`. It verifies ownership and deletes the dedicated sandbox by provider ID. Poll `absent(&execution)` for deletion confirmation. After a lost delete response, check absence before retrying cleanup. Deletion cannot roll back completed commands. Preserve the receipt independently of deletion.

## Deployment limits

Each create requests one CPU, one GB RAM, three GB disk, five minutes absolute TTL, two minutes idle stop and immediate deletion on stop. Select a compatible snapshot and qualify these limits on the target provider version. Enforce shorter user deadlines with cancellation. An HTTP timeout alone cannot kill a remote command. The output cap bounds adapter reads, while provider log storage and remote process writes remain subject to provider quotas. The adapter requests and checks network blocking. Actual network isolation, infrastructure exceptions, capacity limits and TTL enforcement require deployment qualification.

## Workspace jobs

Pass an explicit in-memory UTF-8 path/content map to `Workspace::new`. Both snapshots and output deltas allow 64 files and 1 MiB total content. Paths use alphanumeric characters, dots, underscores and hyphens, with no hidden components. The worker owns authorization for each input. Persist the immutable base and its `manifest_digest()` before dispatch. SHA-256 covers the domain prefix, then each sorted path with a big-endian u32 byte length followed by its 32-byte content digest.

Use `submit_workspace(prepared, command, &inputs, &declared_outputs)` in place of submit. It stages isolated copies under the execution-specific directory in sandbox /tmp and starts the command there. The trusted snapshot and dedicated allocation must provide a private unmounted /tmp and have no concurrent writers before dispatch. Treat partial staging or ambiguous requests as terminal and clean up. No host paths are accepted.

The beta supports input-only execution. Nonempty declared outputs return Denied before network I/O. Toolbox download accepts a path without an atomic no-follow, beneath-directory guarantee. A metadata check cannot secure a later download against a surviving writer. An unknown execution or missing response provides no evidence of deletion.

For independently verified output bytes, `apply_delta(base, current, outputs)` returns an immutable merged workspace or all conflicting paths. Only declared entries participate. Use Some(text) for a file and None only for a verified deletion. Publish the result with a compare-and-set against the current workspace revision and recompute on contention.

[Daytona control plane OpenAPI](https://www.daytona.io/docs/openapi.json) · [Daytona toolbox OpenAPI](https://www.daytona.io/docs/toolbox-openapi.json)
