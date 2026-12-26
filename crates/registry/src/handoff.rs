//! Accept listening sockets from sandboxes over a private Unix socket.
use crate::Registry;
use std::{
    fs, io, mem,
    net::TcpListener,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::fs::PermissionsExt,
    },
    path::Path,
    sync::Arc,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, Interest},
    net::{UnixListener, UnixStream},
};

/// Serve until the process ends. Anyone who can open `socket` can download
/// packages, so it is limited to this user.
pub async fn serve(registry: Arc<Registry>, socket: &Path) -> io::Result<()> {
    match fs::remove_file(socket) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let listener = UnixListener::bind(socket)?;
    fs::set_permissions(socket, fs::Permissions::from_mode(0o600))?;
    loop {
        let (control, _) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                eprintln!("sandbox connection: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            }
        };
        let registry = registry.clone();
        tokio::spawn(async move {
            if let Err(e) = attend(registry, control).await {
                eprintln!("sandbox listener: {e}");
            }
        });
    }
}

/// Serve one sandbox. Its end of the control socket closes when it is gone.
async fn attend(registry: Arc<Registry>, mut control: UnixStream) -> io::Result<()> {
    let listener = loop {
        control.readable().await?;
        match control.try_io(Interest::READABLE, || receive(&control)) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
            result => break result?,
        }
    };
    listener.set_nonblocking(true)?;
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let listener = registry.identity.listen(listener)?;
    let introduction = registry.identity.introduction.as_bytes();
    control.write_u32(introduction.len() as u32).await?;
    control.write_all(introduction).await?;
    let mut end = [0];
    tokio::select! {
        result = axum::serve(listener, registry.router()) => result,
        _ = control.read(&mut end) => Ok(()),
    }
}

/// Take exactly one descriptor, which must be a listening TCP socket.
fn receive(control: &UnixStream) -> io::Result<TcpListener> {
    let mut byte = 0u8;
    let mut data = libc::iovec {
        iov_base: (&mut byte as *mut u8).cast(),
        iov_len: 1,
    };
    // Aligned for cmsghdr, with room for more descriptors than are accepted.
    let mut space = [0u64; 8];
    // SAFETY: a zeroed msghdr is valid and every pointer outlives the call.
    let (message, received) = unsafe {
        let mut message: libc::msghdr = mem::zeroed();
        message.msg_iov = &mut data;
        message.msg_iovlen = 1;
        message.msg_control = space.as_mut_ptr().cast();
        message.msg_controllen = mem::size_of_val(&space) as _;
        let received = libc::recvmsg(control.as_raw_fd(), &mut message, 0);
        (message, received)
    };
    if received < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut descriptors = Vec::new();
    // SAFETY: the kernel filled the control buffer that these macros walk. Each
    // descriptor is new to this process and is owned exactly once.
    unsafe {
        let mut header = libc::CMSG_FIRSTHDR(&message);
        while !header.is_null() {
            if (*header).cmsg_level == libc::SOL_SOCKET && (*header).cmsg_type == libc::SCM_RIGHTS {
                let bytes = (*header).cmsg_len as usize - libc::CMSG_LEN(0) as usize;
                let first = libc::CMSG_DATA(header).cast::<libc::c_int>();
                for i in 0..bytes / mem::size_of::<libc::c_int>() {
                    descriptors.push(OwnedFd::from_raw_fd(first.add(i).read_unaligned()));
                }
            }
            header = libc::CMSG_NXTHDR(&message, header);
        }
    }
    let invalid = || io::Error::other("expected one listening socket");
    let descriptor = descriptors.pop().ok_or_else(invalid)?;
    if !descriptors.is_empty() {
        return Err(invalid());
    }
    let mut accepting: libc::c_int = 0;
    let mut length = mem::size_of_val(&accepting) as libc::socklen_t;
    // SAFETY: both output pointers are live and sized for an int option.
    let status = unsafe {
        libc::fcntl(descriptor.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC);
        libc::getsockopt(
            descriptor.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_ACCEPTCONN,
            (&mut accepting as *mut libc::c_int).cast(),
            &mut length,
        )
    };
    if status != 0 || accepting == 0 {
        return Err(invalid());
    }
    let listener = TcpListener::from(descriptor);
    listener.local_addr()?;
    Ok(listener)
}
