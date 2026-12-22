# Security policy

## Report a vulnerability privately

Use [GitHub private vulnerability reporting](https://github.com/samar-58/regional-objects/security/advisories/new) when available. If the form is unavailable, email the address on [the maintainer's GitHub profile](https://github.com/samar-58) with the subject `Regional Objects security report`. Keep the details out of public issues, discussions, pull requests and CI logs.

Include the commit or release, host OS and architecture, storage backend, enabled features or guest profile, the access an attacker would need, expected behavior and observed impact. A minimal reproduction using synthetic data helps. Remove credentials, private source, customer data, prompts, database contents and deployment URLs. Coordinate disclosure with the maintainer so operators can update.

If a credential was exposed, revoke or rotate it at its issuer immediately. Preserve relevant audit evidence privately. Removing a file from the current branch leaves old commits and copies accessible.

## Scope and support

During development, security fixes target the latest `main`. Report issues affecting older revisions with the affected commit ID. Include the image digest for a self-built deployment. Reports involving authorization, workspace access, sandboxing, stale results, backup integrity, credential handling or build inputs are welcome.

## Operating a self-hosted installation

- The personal launcher assumes one trusted operator. Its token grants access to every configured workspace. Bind the HTTP service to loopback, terminate external traffic with HTTPS and restrict Docker and volume access.
- Give operators, tenants and workers distinct random credentials. Keep internal worker routes on a private network. The worker token spans tenants and pools. Worker routing controls placement. [Authorization and worker API](crates/server/README.md)
- Use the Linux guest build with mandatory seccomp and verify its startup probe. Configure resource controls on the deployment host. Keep the experimental browser disabled until qualified. Its `--no-sandbox` launcher relies on the isolated guest and must stay inside it. [Guest isolation](guests/embedded/README.md)
- Keep credentials, database journals, backups, generated profiles and provider logs outside the checkout and Docker build context. Back up the authority and artifacts together, store the trusted pin independently and rehearse restoration. [Recovery](docs/portable-storage.md)
- Before deploying an update, review dependency and image advisories, rebuild from reviewed locks and test restart and rollback. The source scan covers package lockfiles. Operators maintain the base OS, V8 binaries and any packaged browser, fonts, toolchains or guest disks.
