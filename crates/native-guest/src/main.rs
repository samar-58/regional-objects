//! One offline shell command per process, on the host's own Linux kernel.
//!
//! Speaks the inline protocol of `guest-shell` and passes the same contract
//! tests. The shell runs in fresh namespaces with an in-memory root, no
//! capabilities and a syscall allowlist. Any setup failure rejects the command.
mod protocol;
#[cfg(target_os = "linux")]
mod publish;
#[cfg(target_os = "linux")]
mod registry;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
mod sandbox;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
mod seccomp;

#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
)))]
mod sandbox {
    use crate::protocol::{Failure, Options, Outcome, Request};
    pub fn run(_: &Options, _: &Request) -> Result<Outcome, Failure> {
        Err(Failure::run(
            "guest_failure",
            "the native guest requires Linux on x86-64 or ARM64",
        ))
    }
}

use protocol::{Failure, Options, Request, MAX_REQUEST_BYTES};
use std::{
    io::{BufRead, Read, Write},
    process::ExitCode,
};

fn execute() -> Result<String, Failure> {
    let options = Options::parse(std::env::args().skip(1))?;
    let mut input = Vec::new();
    let mut stdin = std::io::stdin().lock().take(MAX_REQUEST_BYTES as u64 + 1);
    // With a mounted workspace the pipe stays open for the edits.
    if options.checkout.is_some() {
        stdin.read_until(b'\n', &mut input)
    } else {
        stdin.read_to_end(&mut input)
    }
    .map_err(|e| Failure::request("invalid_request", format!("unreadable request: {e}")))?;
    // Publishing edits reads the replies from the same stream.
    drop(stdin);
    let request = Request::parse(&input)?;
    sandbox::run(&options, &request)?.encode()
}

fn main() -> ExitCode {
    match execute() {
        Ok(line) => match writeln!(std::io::stdout().lock(), "{line}") {
            Ok(()) => ExitCode::SUCCESS,
            Err(_) => ExitCode::FAILURE,
        },
        Err(failure) => {
            eprintln!("{}", failure.encode());
            ExitCode::from(failure.exit)
        }
    }
}
