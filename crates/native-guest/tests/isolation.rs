//! Hostile commands against the real sandbox. Requires Linux with
//! unprivileged user namespaces and a static BusyBox at /bin/busybox.
#![cfg(target_os = "linux")]
use serde_json::{json, Value};
use std::{
    io::Write,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

fn start(command: &str, args: &[&str]) -> Child {
    let mut child = Command::new(env!("CARGO_BIN_EXE_regional-native-guest"))
        .args(args)
        .env_clear()
        .env("SECRET", "hunter2")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let request = json!({"command": command, "files": {}}).to_string();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(request.as_bytes()).unwrap();
    child
}

fn run(command: &str) -> Value {
    run_with(command, &[])
}

fn run_with(command: &str, args: &[&str]) -> Value {
    let output = start(command, args).wait_with_output().unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{command}: {error}");
    serde_json::from_slice(&output.stdout).unwrap()
}

fn text(command: &str) -> String {
    run(command)["text"].as_str().unwrap().to_owned()
}

/// Host processes whose command line contains the marker.
fn survivors(marker: &str) -> usize {
    std::fs::read_dir("/proc")
        .unwrap()
        .filter_map(|entry| std::fs::read(entry.ok()?.path().join("cmdline")).ok())
        .filter(|line| String::from_utf8_lossy(line).contains(marker))
        .count()
}

fn wait_until_gone(marker: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while survivors(marker) != 0 {
        assert!(Instant::now() < deadline, "{marker} outlived its command");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn escapes_are_denied() {
    for attempt in [
        "unshare -U true",
        "unshare -m true",
        "mount -t tmpfs none /tmp",
        "mount -o remount,rw /",
        "umount /proc",
        "chroot / true",
        "nc 127.0.0.1 22",
        "ping -c1 127.0.0.1",
        "mknod /tmp/disk b 8 0",
        "echo x > /etc/passwd",
        "echo x > /bin/new",
        "echo x > /proc/sys/kernel/core_pattern",
        "echo b > /proc/sysrq-trigger",
        "cat /proc/1/environ",
        "cat /proc/1/mem",
        "ls /proc/1/root/",
        "ls /proc/1/fd",
        "nsenter -t 1 -m true",
        // Some versions of this tool ignore a refused call, so check the name.
        "hostname changed; grep -q changed /proc/sys/kernel/hostname",
        "su -c true",
    ] {
        // A full root offers more tools and syscalls. This one is the host's own.
        for args in [&[][..], &["--root=/"]] {
            let command = format!("({attempt}) </dev/null >/dev/null 2>&1; echo $?");
            let result = run_with(&command, args);
            assert_ne!(result["text"], "0\n", "{attempt} succeeded with {args:?}");
        }
    }
}

#[test]
fn a_full_root_is_read_only_and_reaches_only_its_own_loopback() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let command = format!(
        "touch /usr/x /etc/x /x 2>/dev/null || echo read-only
         ls -d /home /root /run 2>/dev/null || echo hidden
         (exec 3<>/dev/tcp/127.0.0.1/{port}) 2>/dev/null || echo isolated
         echo $SECRET"
    );
    // Bash provides /dev/tcp. The host test above proves the port is open.
    std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    let script = format!("bash -c '{command}'");
    let result = run_with(&script, &["--root=/"]);
    assert_eq!(result["text"], "read-only\nhidden\nisolated\n\n");
}

/// A root can have other filesystems mounted inside it. Run by hand after
/// `sudo mount -t tmpfs -o mode=777 none /opt/inner`.
#[test]
#[ignore = "needs a filesystem mounted at /opt/inner"]
fn filesystems_mounted_inside_a_root_are_read_only_too() {
    let mounts = std::fs::read_to_string("/proc/mounts").unwrap();
    assert!(mounts.contains(" /opt/inner "), "nothing is mounted there");
    let command = "ls -d /opt/inner; touch /opt/inner/x 2>/dev/null || echo read-only";
    let result = run_with(command, &["--root=/"]);
    assert_eq!(result["text"], "/opt/inner\nread-only\n");
}

#[test]
fn nothing_from_the_host_is_visible() {
    let seen = text("cat /proc/self/environ | tr '\\0' '\\n'; ls /; ls /proc | grep -c '^[0-9]'; grep Cap /proc/self/status; grep Seccomp: /proc/self/status");
    assert!(!seen.contains("hunter2"), "{seen}");
    for line in ["home", "root", "var", "lib"] {
        assert!(!seen.lines().any(|l| l == line), "{line} is visible");
    }
    assert_eq!(seen.matches("0000000000000000").count(), 5, "{seen}");
    assert!(seen.contains("Seccomp:\t2"), "{seen}");
    // Init, the shell and whichever parts of its pipeline have started.
    assert!(seen.lines().any(|l| l == "3" || l == "4"), "{seen}");
}

#[test]
fn background_processes_end_with_the_command() {
    let began = Instant::now();
    assert_eq!(
        text("sleep 7301 & setsid sleep 7302 & (sleep 7303 &) ; echo done"),
        "done\n"
    );
    assert!(began.elapsed() < Duration::from_secs(3));
    for marker in ["7301", "7302", "7303"] {
        wait_until_gone(marker);
    }
}

#[test]
fn killing_the_runner_kills_the_command() {
    let mut child = start("sleep 7401", &[]);
    let deadline = Instant::now() + Duration::from_secs(5);
    while survivors("7401") == 0 {
        assert!(Instant::now() < deadline, "the command never started");
        thread::sleep(Duration::from_millis(5));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    wait_until_gone("7401");
}

#[test]
fn runaway_commands_hit_their_limits() {
    // The shell may fail its next fork and exit, or run until the timeout.
    let began = Instant::now();
    let mut bomb = start("b() { b | b & }; b; sleep 7501", &["--timeout-ms=1500"]);
    assert!(matches!(bomb.wait().unwrap().code(), Some(0 | 3)));
    assert!(began.elapsed() < Duration::from_secs(5));
    wait_until_gone("7501");

    let tasks = text("i=0; while [ $i -lt 200 ]; do sleep 30 & i=$((i+1)); done 2>/dev/null; ls /proc | grep -c '^[0-9]'");
    assert!(tasks.trim().parse::<u32>().unwrap_or(0) <= 64, "{tasks}");

    let filled = text(
        "i=0; while head -c 65536 /dev/zero > /tmp/$i; do i=$((i+1)); done 2>/dev/null; echo $i",
    );
    assert!(
        (200..=256).contains(&filled.trim().parse::<u32>().unwrap()),
        "{filled}"
    );

    // Init ignores its namespace, and a kill-everything signal reaches only
    // this command. This test runs as the same host user and survives it.
    assert_eq!(text("kill -9 1; echo alive"), "alive\n");
    assert_eq!(run("(kill -9 -1)")["exit_code"], 137);
    assert_eq!(run("kill -9 $$")["exit_code"], 137);
}
