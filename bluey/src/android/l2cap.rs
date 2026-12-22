//! L2CAP channels
//!
//! Android only has a blocking API for these, so each channel has a thread for each direction.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Instant;

use jni::objects::{Global, JByteArray};
use jni::{Env, JavaVM};
use log::debug;

use super::bindings::io::github::bluey_project::bluey::{BleDevice, BleSession};
use super::session::JniResultExt;
use super::L2capSocket;
use crate::l2cap::buffered::{BufferedStream, Buffers, Driver, LINGER};
use crate::l2cap::L2capSecurity;
use crate::Result;

const CHUNK: usize = 8 * 1024;

/// A socket that might still be connecting
pub(super) struct Socket {
    jvm: JavaVM,
    jsession: Global<BleSession<'static>>,
    socket: Global<L2capSocket<'static>>,
    buffers: Arc<Buffers>,
    is_closed: AtomicBool,
    is_disconnected: AtomicBool,
    last_write: Mutex<Option<Instant>>,

    // Counts the times that the threads might have something new to do
    wakes: Mutex<u64>,
    woken: Condvar,
}

impl Socket {
    pub(super) fn new(
        env: &mut Env, jsession: &Global<BleSession<'static>>, device: &BleDevice, psm: u16,
        security: L2capSecurity,
    ) -> Result<Self> {
        let encrypted = security == L2capSecurity::Encrypted;
        let socket = jsession
            .create_l2cap_socket(env, device, psm.into(), encrypted)
            .catch(env)?;
        Ok(Self {
            jvm: env.get_java_vm()?,
            jsession: env.new_global_ref(jsession)?,
            socket: env.new_global_ref(&socket)?,
            buffers: Arc::new(Buffers::default()),
            is_closed: AtomicBool::new(false),
            is_disconnected: AtomicBool::new(false),
            last_write: Mutex::new(None),
            wakes: Mutex::new(0),
            woken: Condvar::new(),
        })
    }

    fn with_env<T>(&self, f: impl FnOnce(&mut Env) -> Result<T>) -> Result<T> {
        self.jvm.attach_current_thread(f)
    }

    /// Blocks until the socket connects, or is closed.
    fn connect(&self) -> Result<()> {
        self.with_env(|env| {
            self.jsession
                .connect_l2cap_socket(env, &self.socket)
                .catch(env)
        })
    }

    /// Closes the socket, and ends anything that's blocked on it.
    fn close(&self) {
        if self.is_closed.swap(true, Ordering::SeqCst) {
            return;
        }
        let result = self.with_env(|env| {
            self.jsession
                .close_l2cap_socket(env, &self.socket)
                .catch(env)
        });
        if let Err(err) = result {
            debug!("Ignoring error while closing L2CAP socket: {err}");
        }
        if self.is_disconnected.load(Ordering::SeqCst) {
            self.buffers
                .failed("The peripheral disconnected".to_string());
        } else {
            self.buffers.closed();
        }
        self.wake();
    }

    /// Gives Android time to send what was written, then closes the socket.
    ///
    /// If a socket is closed straight after writing to it, then besides losing the data, Android
    /// sometimes doesn't notice and leaves the channel open until the peripheral disconnects.
    fn close_after_sending(&self) {
        let last_write = *self.last_write.lock().unwrap();
        if let Some(linger) = last_write.and_then(|last| LINGER.checked_sub(last.elapsed())) {
            let guard = self.wakes.lock().unwrap();
            let _guard = self
                .woken
                .wait_timeout_while(guard, linger, |_| !self.is_closed.load(Ordering::SeqCst))
                .unwrap();
        }
        self.close();
    }

    pub(super) fn on_disconnected(self: Arc<Self>) {
        self.is_disconnected.store(true, Ordering::SeqCst);
        thread::spawn(move || self.close());
    }

    fn wake(&self) {
        *self.wakes.lock().unwrap() += 1;
        self.woken.notify_all();
    }

    fn wakes(&self) -> u64 {
        *self.wakes.lock().unwrap()
    }

    fn wait_for_wake_after(&self, wakes: u64) {
        let guard = self.wakes.lock().unwrap();
        let _guard = self
            .woken
            .wait_while(guard, |current| *current == wakes)
            .unwrap();
    }

    fn run_reader(&self) {
        while !self.is_closed.load(Ordering::SeqCst) {
            let wakes = self.wakes();
            let space = self.buffers.space().min(CHUNK);
            if space == 0 {
                self.wait_for_wake_after(wakes);
                continue;
            }
            let received = self.with_env(|env| {
                let buffer = env.new_byte_array(space)?;
                let len = self
                    .jsession
                    .read_l2cap_socket(env, &self.socket, &buffer)
                    .catch(env)?;
                let mut data = vec![0; usize::try_from(len).unwrap_or(0)];
                buffer.get_region(env, 0, &mut data)?;
                Ok(data)
            });
            match received {
                Ok(data) if !data.is_empty() => {
                    let data: Vec<u8> = data.into_iter().map(|byte: i8| byte as u8).collect();
                    self.buffers.receive(&data);
                }
                // Android reports an error when the peripheral closes the channel
                result => {
                    debug!("L2CAP channel ended: {:?}", result.err());
                    break;
                }
            }
        }
        self.close();
    }

    fn run_writer(&self) {
        while !self.is_closed.load(Ordering::SeqCst) {
            let wakes = self.wakes();
            let data = self.buffers.peek_unsent(CHUNK);
            if data.is_empty() {
                if self.buffers.should_close() {
                    break;
                }
                self.wait_for_wake_after(wakes);
                continue;
            }
            *self.last_write.lock().unwrap() = Some(Instant::now());
            let result = self.with_env(|env| {
                let array = env.byte_array_from_slice(&data)?;
                self.jsession
                    .write_l2cap_socket(env, &self.socket, &array)
                    .catch(env)
            });
            if let Err(err) = result {
                debug!("Failed to write to L2CAP channel: {err}");
                break;
            }
            *self.last_write.lock().unwrap() = Some(Instant::now());
            self.buffers.sent(data.len());
        }
        self.close_after_sending();
    }
}

pub(super) struct SocketDriver(Arc<Socket>);

impl Driver for SocketDriver {
    fn wake(&self) {
        self.0.wake();
    }

    fn abort(&self) {
        if !self.0.is_closed.load(Ordering::SeqCst) {
            let socket = self.0.clone();
            thread::spawn(move || socket.close_after_sending());
        }
    }
}

pub(super) async fn connect(socket: Arc<Socket>) -> Result<BufferedStream<SocketDriver>> {
    // Dropping this closes the socket, including if we're cancelled while connecting
    let stream = BufferedStream::new(socket.buffers.clone(), SocketDriver(socket.clone()));
    let connecting = socket.clone();
    tokio::task::spawn_blocking(move || connecting.connect())
        .await
        .map_err(|err| crate::Error::Other(anyhow::anyhow!(err)))??;
    let reader = socket.clone();
    thread::spawn(move || reader.run_reader());
    thread::spawn(move || socket.run_writer());
    Ok(stream)
}
