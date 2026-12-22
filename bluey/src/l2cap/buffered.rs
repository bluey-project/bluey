//! Buffers between an async stream and a system API that isn't async
//!
//! The backend moves data between the [`Buffers`] and the system, and the application uses
//! the [`BufferedStream`]. Both directions are bounded, so that the application and
//! peripheral can't get ahead of each other without limit.

use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures::io::{AsyncRead, AsyncWrite};

pub(crate) const CAPACITY: usize = 64 * 1024;

/// How long to wait after the last write before closing a channel. Neither CoreBluetooth nor
/// Android says when it has sent everything, and closing discards the rest.
///
/// 300 ms was enough to send everything after writing 150 KB from macOS to an iPad, but 100 ms
/// wasn't.
pub(crate) const LINGER: Duration = Duration::from_millis(500);

/// How the stream gets the attention of the backend. These are called without any locks held.
pub(crate) trait Driver: Send + Sync {
    /// There's something to send, space to receive more, or a request to close.
    fn wake(&self);

    /// The application has dropped the stream.
    fn abort(&self);
}

#[derive(Clone, Debug)]
enum End {
    Closed,
    Failed(String),
}

#[derive(Debug, Default)]
struct State {
    received: VecDeque<u8>,
    unsent: VecDeque<u8>,
    // The backend stopped receiving because there wasn't any space
    is_receiving_paused: bool,
    is_closing: bool,
    end: Option<End>,
    reader: Option<Waker>,
    writer: Option<Waker>,
}

#[derive(Debug, Default)]
pub(crate) struct Buffers(Mutex<State>);

fn wake(waker: Option<Waker>) {
    if let Some(waker) = waker {
        waker.wake();
    }
}

impl Buffers {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }

    /// How much can be received. If this is 0 then the driver is woken once there's space.
    pub(crate) fn space(&self) -> usize {
        let mut state = self.state();
        let space = CAPACITY.saturating_sub(state.received.len());
        state.is_receiving_paused = space == 0;
        space
    }

    pub(crate) fn receive(&self, data: &[u8]) {
        let waker = {
            let mut state = self.state();
            state.received.extend(data);
            state.reader.take()
        };
        wake(waker);
    }

    /// Copies the next bytes to send, without removing them.
    pub(crate) fn peek_unsent(&self, max_len: usize) -> Vec<u8> {
        let state = self.state();
        state.unsent.iter().take(max_len).copied().collect()
    }

    /// Removes bytes that have been sent.
    pub(crate) fn sent(&self, len: usize) {
        let waker = {
            let mut state = self.state();
            state.unsent.drain(..len);
            state.writer.take()
        };
        wake(waker);
    }

    /// Whether to close the channel now, with everything sent
    pub(crate) fn should_close(&self) -> bool {
        let state = self.state();
        state.is_closing && state.unsent.is_empty()
    }

    fn end(&self, end: End) {
        let wakers = {
            let mut state = self.state();
            if state.end.is_none() {
                state.end = Some(end);
            }
            [state.reader.take(), state.writer.take()]
        };
        wakers.into_iter().for_each(wake);
    }

    /// The channel closed. Anything that was received can still be read.
    pub(crate) fn closed(&self) {
        self.end(End::Closed);
    }

    /// The channel failed. Anything that was received can still be read.
    pub(crate) fn failed(&self, reason: String) {
        self.end(End::Failed(reason));
    }
}

pub(crate) struct BufferedStream<D: Driver> {
    buffers: Arc<Buffers>,
    driver: D,
}

impl<D: Driver> BufferedStream<D> {
    pub(crate) fn new(buffers: Arc<Buffers>, driver: D) -> Self {
        Self { buffers, driver }
    }
}

impl<D: Driver> Drop for BufferedStream<D> {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

fn write_error(end: &End) -> io::Error {
    let reason = match end {
        End::Closed => "The L2CAP channel is closed",
        End::Failed(reason) => reason,
    };
    io::Error::new(io::ErrorKind::BrokenPipe, reason.to_string())
}

impl<D: Driver + Unpin> AsyncRead for BufferedStream<D> {
    fn poll_read(
        self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let mut state = self.buffers.state();
        if state.received.is_empty() {
            return match &state.end {
                Some(End::Closed) => Poll::Ready(Ok(0)),
                Some(End::Failed(reason)) => Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    reason.clone(),
                ))),
                None => {
                    state.reader = Some(cx.waker().clone());
                    Poll::Pending
                }
            };
        }
        let len = io::Read::read(&mut state.received, buf)?;
        // Waiting for a reasonable amount of space avoids waking the driver for every read
        let resume = state.is_receiving_paused && state.received.len() <= CAPACITY / 2;
        if resume {
            state.is_receiving_paused = false;
        }
        drop(state);
        if resume {
            self.driver.wake();
        }
        Poll::Ready(Ok(len))
    }
}

impl<D: Driver + Unpin> AsyncWrite for BufferedStream<D> {
    fn poll_write(
        self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut state = self.buffers.state();
        if state.is_closing {
            return Poll::Ready(Err(write_error(&End::Closed)));
        }
        if let Some(end) = &state.end {
            return Poll::Ready(Err(write_error(end)));
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let len = buf.len().min(CAPACITY.saturating_sub(state.unsent.len()));
        if len == 0 {
            state.writer = Some(cx.waker().clone());
            return Poll::Pending;
        }
        state.unsent.extend(&buf[..len]);
        drop(state);
        self.driver.wake();
        Poll::Ready(Ok(len))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut state = self.buffers.state();
        if state.unsent.is_empty() {
            return Poll::Ready(Ok(()));
        }
        if let Some(end) = &state.end {
            return Poll::Ready(Err(write_error(end)));
        }
        state.writer = Some(cx.waker().clone());
        Poll::Pending
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut state = self.buffers.state();
        if let Some(end) = &state.end {
            return Poll::Ready(if state.unsent.is_empty() {
                Ok(())
            } else {
                Err(write_error(end))
            });
        }
        state.writer = Some(cx.waker().clone());
        let was_closing = std::mem::replace(&mut state.is_closing, true);
        drop(state);
        if !was_closing {
            self.driver.wake();
        }
        Poll::Pending
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use futures::io::{AsyncReadExt, AsyncWriteExt};
    use futures::FutureExt;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[derive(Clone, Default)]
    struct Counts(Arc<(AtomicU32, AtomicU32)>);

    impl Driver for Counts {
        fn wake(&self) {
            self.0 .0.fetch_add(1, Ordering::SeqCst);
        }
        fn abort(&self) {
            self.0 .1.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn stream() -> (Arc<Buffers>, BufferedStream<Counts>, Counts) {
        let buffers = Arc::new(Buffers::default());
        let counts = Counts::default();
        let stream = BufferedStream::new(buffers.clone(), counts.clone());
        (buffers, stream, counts)
    }

    #[test]
    fn received_data_is_readable_after_the_end() {
        for fail in [false, true] {
            let (buffers, mut stream, _) = stream();
            let mut buf = [0; 8];
            assert!(stream.read(&mut buf).now_or_never().is_none());
            buffers.receive(b"abc");
            if fail {
                buffers.failed("gone".to_string());
            } else {
                buffers.closed();
            }
            assert_eq!(stream.read(&mut buf).now_or_never().unwrap().unwrap(), 3);
            assert_eq!(&buf[..3], b"abc");
            let end = stream.read(&mut buf).now_or_never().unwrap();
            assert_eq!(end.is_err(), fail);
            assert_eq!(end.unwrap_or(0), 0);
            assert!(stream.write(b"x").now_or_never().unwrap().is_err());
        }
    }

    #[test]
    fn receiving_resumes_after_a_slow_reader() {
        let (buffers, mut stream, counts) = stream();
        assert_eq!(buffers.space(), CAPACITY);
        buffers.receive(&vec![1; CAPACITY]);
        assert_eq!(buffers.space(), 0);

        let mut buf = vec![0; CAPACITY / 2 - 1];
        stream.read_exact(&mut buf).now_or_never().unwrap().unwrap();
        assert_eq!(counts.0 .0.load(Ordering::SeqCst), 0);
        stream.read_exact(&mut [0]).now_or_never().unwrap().unwrap();
        assert_eq!(counts.0 .0.load(Ordering::SeqCst), 1);
        assert_eq!(buffers.space(), CAPACITY / 2);
    }

    #[test]
    fn writing_waits_for_space() {
        let (buffers, mut stream, _) = stream();
        let data = vec![1; CAPACITY + 1];
        let written = stream.write(&data).now_or_never().unwrap().unwrap();
        assert_eq!(written, CAPACITY);
        assert!(stream.write(b"x").now_or_never().is_none());
        assert!(stream.flush().now_or_never().is_none());
        assert_eq!(buffers.peek_unsent(10).len(), 10);
        buffers.sent(10);
        assert_eq!(stream.write(&data).now_or_never().unwrap().unwrap(), 10);
        buffers.sent(CAPACITY);
        stream.flush().now_or_never().unwrap().unwrap();
    }

    #[test]
    fn closing_sends_everything_first() {
        let (buffers, mut stream, counts) = stream();
        stream.write_all(b"abc").now_or_never().unwrap().unwrap();
        assert!(stream.close().now_or_never().is_none());
        assert!(!buffers.should_close());
        assert!(stream.write(b"x").now_or_never().unwrap().is_err());
        buffers.sent(3);
        assert!(buffers.should_close());
        buffers.closed();
        stream.close().now_or_never().unwrap().unwrap();
        drop(stream);
        assert_eq!(counts.0 .1.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn closing_reports_unsent_data() {
        let (buffers, mut stream, _) = stream();
        stream.write_all(b"abc").now_or_never().unwrap().unwrap();
        buffers.closed();
        assert!(stream.flush().now_or_never().unwrap().is_err());
        assert!(stream.close().now_or_never().unwrap().is_err());
    }
}
