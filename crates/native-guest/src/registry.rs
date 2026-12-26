//! Give the package gateway a listener inside this command's own network
//! namespace, and point the registry's name at it. The command can reach that
//! one service and nothing else.
use std::{
    ffi::CStr,
    fs,
    io::{self, Read},
    mem,
    net::TcpListener,
    os::{fd::AsRawFd, unix::net::UnixStream},
    path::Path,
    time::Duration,
};

const ADDRESS: &str = "127.0.0.1:443";
/// Paths in the guest root.
pub const HOSTS: &str = "/run/hosts";
const AUTHORITY: &str = "/run/registry.pem";

/// Trust the gateway's certificate, and keep package managers' own caches out
/// of the workspace.
pub const ENVIRONMENT: [&CStr; 6] = [
    c"NODE_EXTRA_CA_CERTS=/run/registry.pem",
    c"npm_config_cache=/tmp/.npm",
    c"npm_config_audit=false",
    c"npm_config_fund=false",
    c"npm_config_update_notifier=false",
    c"BUN_INSTALL_CACHE_DIR=/tmp/.bun",
];

/// What the gateway says about itself.
pub struct Introduction {
    hosts: String,
    authority: String,
}

impl Introduction {
    fn parse(text: &str) -> io::Result<Self> {
        let invalid = || io::Error::other("unexpected introduction");
        let (names, authority) = text.split_once("\n\n").ok_or_else(invalid)?;
        let mut hosts = String::from("127.0.0.1 localhost\n::1 localhost\n");
        for name in names.lines() {
            let valid = |b: u8| b.is_ascii_alphanumeric() || b".-".contains(&b);
            if name.is_empty() || !name.bytes().all(valid) {
                return Err(invalid());
            }
            hosts.push_str(&format!("127.0.0.1 {name}\n"));
        }
        Ok(Self {
            hosts,
            authority: authority.to_owned(),
        })
    }

    /// Write both files below the guest root, before it becomes read-only.
    pub fn write(&self, root: &str) -> io::Result<()> {
        fs::create_dir_all(format!("{root}/run"))?;
        fs::write(format!("{root}{HOSTS}"), &self.hosts)?;
        fs::write(format!("{root}{AUTHORITY}"), &self.authority)
    }
}

/// The gateway serves this command for as long as the connection stays open.
pub fn connect(socket: &Path) -> io::Result<UnixStream> {
    let gateway = UnixStream::connect(socket)?;
    gateway.set_read_timeout(Some(Duration::from_secs(10)))?;
    Ok(gateway)
}

pub fn offer(mut gateway: &UnixStream) -> io::Result<Introduction> {
    let listener = TcpListener::bind(ADDRESS)?;
    let byte = b"L";
    let mut data = libc::iovec {
        iov_base: byte.as_ptr().cast_mut().cast(),
        iov_len: 1,
    };
    // Aligned for cmsghdr and large enough for one descriptor.
    let mut space = [0u64; 4];
    // SAFETY: a zeroed msghdr is valid. The control buffer has room for the one
    // header and descriptor written here, and everything outlives the call.
    let sent = unsafe {
        let descriptor = listener.as_raw_fd();
        let size = mem::size_of_val(&descriptor) as u32;
        let mut message: libc::msghdr = mem::zeroed();
        message.msg_iov = &mut data;
        message.msg_iovlen = 1;
        message.msg_control = space.as_mut_ptr().cast();
        message.msg_controllen = libc::CMSG_SPACE(size) as _;
        let header = libc::CMSG_FIRSTHDR(&message);
        (*header).cmsg_level = libc::SOL_SOCKET;
        (*header).cmsg_type = libc::SCM_RIGHTS;
        (*header).cmsg_len = libc::CMSG_LEN(size) as _;
        libc::CMSG_DATA(header)
            .cast::<libc::c_int>()
            .write_unaligned(descriptor);
        libc::sendmsg(gateway.as_raw_fd(), &message, libc::MSG_NOSIGNAL)
    };
    if sent != 1 {
        return Err(io::Error::last_os_error());
    }
    let mut length = [0; 4];
    gateway.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length) as usize;
    if length > 64 * 1024 {
        return Err(io::Error::other("introduction is too large"));
    }
    let mut text = vec![0; length];
    gateway.read_exact(&mut text)?;
    Introduction::parse(&String::from_utf8_lossy(&text))
}
