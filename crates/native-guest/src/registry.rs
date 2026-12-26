//! Give the package gateway a listener inside this command's own network
//! namespace. The command can reach that one address and nothing else.
use std::{
    ffi::CStr,
    io::{self, Read},
    mem,
    net::TcpListener,
    os::{fd::AsRawFd, unix::net::UnixStream},
    path::Path,
    time::Duration,
};

const ADDRESS: &str = "127.0.0.1:4873";

/// Send every package manager to the listener, and keep their own caches out
/// of the workspace.
pub const ENVIRONMENT: [&CStr; 7] = [
    c"npm_config_registry=http://127.0.0.1:4873/",
    c"npm_config_cache=/tmp/.npm",
    c"npm_config_audit=false",
    c"npm_config_fund=false",
    c"npm_config_update_notifier=false",
    c"BUN_CONFIG_REGISTRY=http://127.0.0.1:4873/",
    c"BUN_INSTALL_CACHE_DIR=/tmp/.bun",
];

/// The gateway serves this command for as long as the connection stays open.
pub fn connect(socket: &Path) -> io::Result<UnixStream> {
    let gateway = UnixStream::connect(socket)?;
    gateway.set_read_timeout(Some(Duration::from_secs(10)))?;
    Ok(gateway)
}

pub fn offer(mut gateway: &UnixStream) -> io::Result<()> {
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
    let mut reply = [0];
    gateway.read_exact(&mut reply)?;
    if reply != *b"K" {
        return Err(io::Error::other("unexpected reply"));
    }
    Ok(())
}
