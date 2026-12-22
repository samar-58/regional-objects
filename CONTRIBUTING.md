# Contributing to Regional Objects

Use a public issue for a reproducible bug or proposed change. For a suspected vulnerability, follow the [private reporting process](SECURITY.md).

Start with a small branch from `main`. Describe the behavior, the change and how you verified it. Include regression coverage for changes to authorization, persisted formats, retry, recovery or isolation. Explain how older data is read and how an operator can roll back a format change.

Run the relevant checks from the repository root. The local demo uses temporary databases and synthetic credentials.

```sh
python3 -B ops/demo/smoke.py
cargo fmt --all --check
cargo clippy --workspace --all-features --all-targets --locked -- -D warnings
cargo test --workspace --all-features --locked
```

For guest, SDK or integration changes, use the pinned dependencies and the matching commands in [CI](.github/workflows/rust.yml). Include the tests you ran and any skipped platform or provider checks in the pull request.

Use synthetic examples. Review staged files for credentials, local paths and identifying data before committing. Run the [security checks](.github/workflows/security.yml) when changing dependencies or publishing qualification results. Document the source and terms of any added third-party code or assets in [Third-party software](THIRD_PARTY.md).

By contributing, you agree to provide your original contributions under the project's [MIT License](LICENSE). Submit only material you have permission to contribute.
