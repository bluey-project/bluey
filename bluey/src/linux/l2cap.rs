//! L2CAP channels, which use kernel sockets instead of BlueZ's D-Bus API

use std::future::Future;
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use std::time::Duration;

use bluer::l2cap::{Security, SecurityLevel, Socket, SocketAddr, Stream};
use bluer::{Adapter, Device};
use futures::io::{AsyncRead, AsyncWrite};
use tokio::io::ReadBuf;
use tokio::task::JoinHandle;
use tokio::time::Sleep;

use crate::l2cap::L2capSecurity;
use crate::{Error, Result};

const POLL_INTERVAL: Duration = Duration::from_millis(5);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);

impl From<io::Error> for Error {
    fn from(err: io::Error) -> Self {
        match err.kind() {
            io::ErrorKind::PermissionDenied => Error::PeripheralAccessDenied,
            io::ErrorKind::HostUnreachable
            | io::ErrorKind::NotConnected
            | io::ErrorKind::TimedOut => Error::PeripheralUnreachable,
            _ => Error::Other(anyhow::anyhow!("Failed to open L2CAP channel: {err}")),
        }
    }
}

pub(super) struct L2capStream {
    stream: Stream,
    // What the kernel reports when there's nothing left to send
    idle_output: u32,
    flush_timer: Option<Pin<Box<Sleep>>>,
    closing: Option<JoinHandle<()>>,
}

pub(super) async fn open(
    adapter: &Adapter, device: &Device, psm: u16, security: L2capSecurity,
) -> Result<L2capStream> {
    // The kernel only uses the existing connection if the address type matches
    let address_type = device.address_type().await?;
    let socket = Socket::new_stream()?;
    socket.bind(SocketAddr::new(
        adapter.address().await?,
        adapter.address_type().await?,
        0,
    ))?;
    if security == L2capSecurity::Encrypted {
        socket.set_security(Security {
            level: SecurityLevel::Medium,
            key_size: 0,
        })?;
    }
    let stream = socket
        .connect(SocketAddr::new(device.address(), address_type, psm))
        .await?;
    wait_until_connected(&stream).await?;
    let idle_output = stream.as_ref().output_buffer()?;
    Ok(L2capStream {
        stream,
        idle_output,
        flush_timer: None,
        closing: None,
    })
}

/// Waits for a connection to complete. `bluer` can return before then, because it can use
/// readiness from before the socket started connecting.
async fn wait_until_connected(stream: &Stream) -> io::Result<()> {
    loop {
        let mut poll = libc::pollfd {
            fd: stream.as_raw_fd(),
            events: libc::POLLOUT,
            revents: 0,
        };
        // Safety: this is a pointer to one local, and it doesn't block
        if unsafe { libc::poll(&mut poll, 1, 0) } < 0 {
            return Err(io::Error::last_os_error());
        }
        if poll.revents & (libc::POLLERR | libc::POLLHUP) != 0 {
            take_error(stream)?;
            return Err(io::ErrorKind::NotConnected.into());
        }
        if poll.revents & libc::POLLOUT != 0 {
            return Ok(());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

fn take_error(socket: &impl AsRawFd) -> io::Result<()> {
    let mut err: libc::c_int = 0;
    let mut len = std::mem::size_of_val(&err) as libc::socklen_t;
    // Safety: the pointers are to locals with the size that's given
    let result = unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_ERROR,
            (&mut err as *mut libc::c_int).cast(),
            &mut len,
        )
    };
    match (result, err) {
        (0, 0) => Ok(()),
        (0, err) => Err(io::Error::from_raw_os_error(err)),
        _ => Err(io::Error::last_os_error()),
    }
}

impl AsyncRead for L2capStream {
    fn poll_read(
        mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let mut buf = ReadBuf::new(buf);
        let stream = Pin::new(&mut self.stream);
        match ready!(tokio::io::AsyncRead::poll_read(stream, cx, &mut buf)) {
            // This is how the kernel reports that the peripheral closed the channel, after
            // everything it sent has been read. Losing the connection can give other errors.
            Err(err) if err.kind() == io::ErrorKind::ConnectionReset => Poll::Ready(Ok(0)),
            result => Poll::Ready(result.map(|()| buf.filled().len())),
        }
    }
}

impl AsyncWrite for L2capStream {
    fn poll_write(
        mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        tokio::io::AsyncWrite::poll_write(Pin::new(&mut self.stream), cx, buf)
    }

    /// Waits for the kernel to send everything, since it would discard the rest on closing.
    /// There's no notification for this.
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            if self.stream.as_ref().output_buffer()? == self.idle_output {
                self.flush_timer = None;
                return Poll::Ready(Ok(()));
            }
            // This fails if the channel has closed
            self.stream.peer_addr()?;
            let timer = self
                .flush_timer
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(POLL_INTERVAL)));
            ready!(timer.as_mut().poll(cx));
            self.flush_timer = None;
        }
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.closing.is_none() {
            ready!(self.as_mut().poll_flush(cx))?;
            let fd = self.stream.as_raw_fd();
            // Safety: we own the stream, so it's still open
            let socket = unsafe { BorrowedFd::borrow_raw(fd) }.try_clone_to_owned()?;
            self.closing = Some(tokio::task::spawn_blocking(move || shutdown(&socket)));
        }
        let closing = self.closing.as_mut().unwrap();
        if !closing.is_finished() {
            ready!(Pin::new(closing).poll(cx)).map_err(io::Error::other)?;
        }
        Poll::Ready(Ok(()))
    }
}

/// Closes a channel and waits for the peripheral to confirm it. Otherwise a new channel for
/// the same PSM can arrive while the peripheral is still closing this one, and iOS resets it.
fn shutdown(socket: &impl AsRawFd) {
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: CLOSE_TIMEOUT.as_secs() as libc::c_int,
    };
    // Safety: the pointer is to a local with the size that's given. Errors don't matter here,
    // since they mean that the channel has already closed.
    unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            (&linger as *const libc::linger).cast(),
            std::mem::size_of_val(&linger) as libc::socklen_t,
        );
        libc::shutdown(socket.as_raw_fd(), libc::SHUT_RDWR);
    }
}
