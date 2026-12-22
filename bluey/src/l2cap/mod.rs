//! L2CAP connection-oriented channels

use std::fmt;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::io::{AsyncRead, AsyncWrite};

use crate::peripheral::Peripheral;

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "android", test))]
pub(crate) mod buffered;

/// The security needed for an L2CAP channel
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum L2capSecurity {
    /// Don't ask for any security. The peripheral might still require the link to be
    /// encrypted, in which case the system may pair with it.
    #[default]
    None,

    /// Require the link to be encrypted, pairing with the peripheral if necessary.
    ///
    /// # Portability
    ///
    /// Core Bluetooth leaves this up to the peripheral, so opening a channel on macOS or
    /// iOS fails with [`Error::Unsupported`](crate::Error::Unsupported).
    Encrypted,
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) trait BackendL2capStream: AsyncRead + AsyncWrite + Unpin + Send {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: AsyncRead + AsyncWrite + Unpin + Send> BackendL2capStream for T {}

#[cfg(target_arch = "wasm32")]
pub(crate) trait BackendL2capStream: AsyncRead + AsyncWrite + Unpin {}
#[cfg(target_arch = "wasm32")]
impl<T: AsyncRead + AsyncWrite + Unpin> BackendL2capStream for T {}

/// An open L2CAP connection-oriented channel
///
/// This is a reliable, ordered stream of bytes in each direction. Packet boundaries aren't
/// preserved, so applications need their own framing if they send separate messages.
///
/// Use the extension traits [`AsyncReadExt`] and [`AsyncWriteExt`] to read and write.
/// [`AsyncReadExt::split`] gives separate halves that can be used at the same time.
///
/// Reading returns 0 bytes once the peripheral has closed the channel. Disconnecting from the
/// peripheral ends its channels too, which might be reported as an error instead.
///
/// Dropping a channel closes it straight away, and can discard data that was written but not
/// sent yet. Use [`AsyncWriteExt::close`] to send everything first. That closes both
/// directions, since L2CAP can't close them separately.
///
/// This keeps a reference to the [`Peripheral`], so the peripheral stays connected.
///
/// # Portability
///
/// macOS, iOS and Android don't say when data has been sent, so closing a channel there waits for
/// half a second after the last write. The end of the data can still be lost if the peripheral is slow
/// to receive it. If that matters, have the peripheral acknowledge the data before closing.
///
/// [`AsyncReadExt`]: futures::io::AsyncReadExt
/// [`AsyncReadExt::split`]: futures::io::AsyncReadExt::split
/// [`AsyncWriteExt`]: futures::io::AsyncWriteExt
/// [`AsyncWriteExt::close`]: futures::io::AsyncWriteExt::close
pub struct L2capChannel {
    // This is first so that the channel closes before we let go of the peripheral
    stream: Box<dyn BackendL2capStream>,
    peripheral: Peripheral,
    psm: u16,
}

impl L2capChannel {
    pub(crate) fn new(
        stream: Box<dyn BackendL2capStream>, peripheral: Peripheral, psm: u16,
    ) -> Self {
        Self {
            stream,
            peripheral,
            psm,
        }
    }

    pub fn peripheral(&self) -> &Peripheral {
        &self.peripheral
    }

    /// The PSM that was used to open the channel
    pub fn psm(&self) -> u16 {
        self.psm
    }
}

impl fmt::Debug for L2capChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("L2capChannel")
            .field("peripheral", &self.peripheral)
            .field("psm", &self.psm)
            .finish()
    }
}

impl AsyncRead for L2capChannel {
    fn poll_read(
        mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for L2capChannel {
    fn poll_write(
        mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.stream).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.stream).poll_close(cx)
    }
}
