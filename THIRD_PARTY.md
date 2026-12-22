# Third-party software and redistribution

The [MIT License](LICENSE) covers original Regional Objects source and documentation. You may use it commercially, modify it and keep forks private. Include the copyright and permission notice with copies or substantial portions. Dependencies and packaged assets retain their own licenses.

## Source and build inputs

The source checkout includes manifests, lockfiles, build instructions and first-party launchers. The default Rust library can run without a guest. The personal Docker build downloads dependencies and includes an embedded guest executable. Those two distributions have different contents.

| Component | Where it enters the build | Terms to retain or review |
| --- | --- | --- |
| Rust runtime and service | [Workspace lock](Cargo.lock), including bundled SQLite through rusqlite | SQLite is public domain. Review the license files and notices from each linked Rust and native dependency for the selected target and features. |
| TypeScript SDK and MCP bridge | [SDK lock](sdk/typescript/package-lock.json) and [MCP lock](integrations/mcp/package-lock.json) | Effect uses MIT. The MCP SDK and Zod use MIT. Preserve applicable notices when bundling dependencies. |
| Embedded JavaScript host | [Embedded lock](guests/embedded/Cargo.lock) | Deno core uses MIT. V8 has BSD-style terms and incorporates third-party software. Include licenses and notices for the exact linked V8 build and its components when distributing binaries. |
| Unkernel | [Guest shell lock](guest-shell/package-lock.json), version `0.3.0-261130-3ef745b` | The npm package declares `MIT AND GPL-2.0-only`. Its JavaScript SDK uses MIT. The kernel bundle contains Linux 7.3 and Alpine BusyBox 1.37.0 under GPL version 2. See [upstream notices](https://github.com/pithings/unkernel/blob/3ef745b/THIRD-PARTY.md). |
| Optional offline profiles | [Profile definitions](profiles), prepared by the operator | Review each Debian package, toolchain, browser executable, shared library, font and cached application dependency. Image integrity checks establish which bytes are used. Distribution rights depend on the individual components. |

The embedded host includes Unkernel's [SDK core](guests/embedded/src/startup.rs) and [kernel bytes](guests/embedded/src/toolchain.rs). The [personal image](ops/railway/Dockerfile) carries the project license and this guide under `/usr/share/doc/regional-objects/`, with Unkernel's upstream license texts and notices in its `unkernel/` subdirectory. Installing the npm package separately provides the same upstream files in `guest-shell/node_modules/unkernel/`.

## Before distributing an executable or image

1. Inventory the exact build, including native libraries, base image, embedded bytes and optional profiles. Preserve the matching license texts, copyright notices and required attributions. Keep the source revision, lockfiles and digests with the build record.
2. For GPLv2 components, prepare the complete corresponding machine-readable source for the exact versions distributed, including modifications, configuration, patches and scripts controlling compilation and installation. For downloads, provide equivalent access to that source alongside the binaries as described in [GPLv2 section 3](https://www.gnu.org/licenses/old-licenses/gpl-2.0.html#section3). An upstream homepage or the notices in the image alone are insufficient.
3. Review the terms that apply to the combined executable and any added assets. A source-only release can leave reviewed third-party downloads to the builder. Keep locally built guest binaries and images private until the distribution package and corresponding source are ready.

The optional Claude Code CLI qualification obtains the proprietary CLI separately. Exclude it and its credentials from published artifacts. [CLI qualification](qualification/guest-cli/README.md)

## Earlier revisions

The former dashboard included JetBrains Mono and Manrope under the SIL Open Font License 1.1. Commit `1c214e2` added both fonts with their copyright and license texts in `crates/server/src/dashboard/`. Commit `d223235` removed them together. Keep those notices with copies made from the older revisions.
