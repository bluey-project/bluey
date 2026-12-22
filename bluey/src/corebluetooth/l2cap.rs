//! L2CAP channels
//!
//! CoreBluetooth provides these as a pair of `NSStream`s. Their events are delivered to the
//! dispatch queue used for everything else, since there might not be a run loop.

use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::ptr::NonNull;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dispatch2::{DispatchQueue, DispatchRetained, DispatchTime};
use objc2::rc::{autoreleasepool, Retained};
use objc2::runtime::ProtocolObject;
use objc2_core_bluetooth::{CBL2CAPChannel, CBPeripheral};
use objc2_core_foundation::{CFReadStream, CFWriteStream};
use objc2_foundation::{NSInputStream, NSOutputStream, NSStream, NSStreamEvent, NSStreamStatus};
use tokio::sync::oneshot;

use crate::corebluetooth::dispatch::{BluetoothDispatchState, CoreBluetoothDelegates};
use crate::corebluetooth::dispatch_specific::DispatchSpecific;
use crate::l2cap::buffered::{BufferedStream, Buffers, Driver, LINGER};
use crate::{Error, Result};

const CHUNK: usize = 8 * 1024;

// CoreBluetooth only allows one channel for each PSM of a peripheral, and doesn't say when it
// has finished closing the last one
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY_INTERVAL: Duration = Duration::from_millis(50);

pub type Stream = BufferedStream<QueueDriver>;

/// Lets the application's end of a channel reach its state on the dispatch queue
pub struct QueueDriver {
    queue: DispatchRetained<DispatchQueue>,
    id: u32,
}

/// Accesses the state from the dispatch queue
fn with_state(f: impl FnOnce(&mut BluetoothDispatchState)) {
    // The queue might not release objects until much later
    autoreleasepool(|_| DispatchSpecific::<BluetoothDispatchState>::with_mut(f));
}

fn run_later(
    queue: &DispatchQueue, delay: Duration,
    f: impl FnOnce(&mut BluetoothDispatchState) + Send + 'static,
) {
    let when = DispatchTime::try_from(delay).unwrap_or(DispatchTime::NOW);
    let _ = queue.after(when, move || with_state(f));
}

impl QueueDriver {
    fn run(&self, f: fn(&mut L2capState, u32)) {
        let id = self.id;
        self.queue
            .exec_async(move || with_state(|state| f(&mut state.l2cap, id)));
    }
}

impl Driver for QueueDriver {
    fn wake(&self) {
        self.run(L2capState::pump);
    }

    fn abort(&self) {
        self.run(L2capState::close);
    }
}

pub struct OpenRequest {
    pub psm: u16,
    pub queue: DispatchRetained<DispatchQueue>,
    pub response_tx: oneshot::Sender<Result<Stream>>,
}

struct Channel {
    id: u32,
    queue: DispatchRetained<DispatchQueue>,
    identifier: String,
    psm: u16,
    input: Retained<NSInputStream>,
    output: Retained<NSOutputStream>,
    buffers: Arc<Buffers>,
    last_write: Cell<Option<Instant>>,
    // The channel disconnects if this is released
    _channel: Retained<CBL2CAPChannel>,
}

impl Channel {
    /// Moves as much data as possible in both directions. Returns false if the channel has
    /// finished.
    fn pump(&self) -> bool {
        while unsafe { self.output.hasSpaceAvailable() } {
            let mut data = self.buffers.peek_unsent(CHUNK);
            let Some(ptr) = NonNull::new(data.as_mut_ptr()).filter(|_| !data.is_empty()) else {
                break;
            };
            match unsafe { self.output.write_maxLength(ptr, data.len()) } {
                0 => break,
                len if len < 0 => {
                    self.fail(&self.output);
                    return false;
                }
                len => {
                    self.last_write.set(Some(Instant::now()));
                    self.buffers.sent(len as usize);
                }
            }
        }
        if self.buffers.should_close() {
            let linger = self
                .last_write
                .get()
                .and_then(|last_write| LINGER.checked_sub(last_write.elapsed()));
            let Some(linger) = linger.filter(|linger| !linger.is_zero()) else {
                self.buffers.closed();
                return false;
            };
            let id = self.id;
            run_later(&self.queue, linger, move |state| state.l2cap.pump(id));
        }
        loop {
            let space = self.buffers.space().min(CHUNK);
            if space == 0 || !unsafe { self.input.hasBytesAvailable() } {
                break;
            }
            let mut data = vec![0u8; space];
            let ptr = NonNull::new(data.as_mut_ptr()).unwrap();
            match unsafe { self.input.read_maxLength(ptr, space) } {
                0 => break,
                len if len < 0 => {
                    self.fail(&self.input);
                    return false;
                }
                len => self.buffers.receive(&data[..len as usize]),
            }
        }
        if unsafe { self.input.streamStatus() } == NSStreamStatus::AtEnd {
            self.buffers.closed();
            return false;
        }
        true
    }

    fn fail(&self, stream: &NSStream) {
        let reason = unsafe { stream.streamError() }
            .map(|err| err.localizedDescription().to_string())
            .unwrap_or_else(|| "The L2CAP channel failed".to_string());
        self.buffers.failed(reason);
    }

    fn is(&self, stream: &NSStream) -> bool {
        let input: &NSStream = &self.input;
        let output: &NSStream = &self.output;
        std::ptr::eq(input, stream) || std::ptr::eq(output, stream)
    }
}

impl Drop for Channel {
    fn drop(&mut self) {
        unsafe {
            self.input.setDelegate(None);
            self.output.setDelegate(None);
            self.input.close();
            self.output.close();
            read_stream(&self.input).set_dispatch_queue(None);
            write_stream(&self.output).set_dispatch_queue(None);
        }
    }
}

fn read_stream(stream: &NSInputStream) -> &CFReadStream {
    // Safety: these types are toll-free bridged
    unsafe { &*(stream as *const NSInputStream).cast() }
}

fn write_stream(stream: &NSOutputStream) -> &CFWriteStream {
    // Safety: these types are toll-free bridged
    unsafe { &*(stream as *const NSOutputStream).cast() }
}

/// The channels of all peripherals. This is only used on the dispatch queue.
#[derive(Default)]
pub struct L2capState {
    channels: HashMap<u32, Channel>,
    next_id: u32,

    // Keyed by the peripheral identifier. Only the first request for each has been started,
    // because CoreBluetooth doesn't say which one a failure is for.
    requests: HashMap<String, VecDeque<OpenRequest>>,

    // When channels were closed, by peripheral identifier and PSM
    closed: HashMap<(String, u16), Instant>,
}

impl L2capState {
    pub fn request_open(
        &mut self, peripheral: &CBPeripheral, identifier: String, request: OpenRequest,
    ) {
        let psm = request.psm;
        let requests = self.requests.entry(identifier).or_default();
        requests.push_back(request);
        if requests.len() == 1 {
            unsafe { peripheral.openL2CAPChannel(psm) };
        }
    }

    pub fn on_open(
        &mut self, peripheral: &CBPeripheral, identifier: String,
        delegate: &CoreBluetoothDelegates, result: Result<Retained<CBL2CAPChannel>>,
    ) {
        let Some(requests) = self.requests.get_mut(&identifier) else {
            log::warn!("L2CAP channel opened for {identifier} without a request");
            return;
        };
        if let (Err(_), Some(request)) = (&result, requests.front()) {
            let closed = self.closed.get(&(identifier.clone(), request.psm));
            if closed.is_some_and(|closed| closed.elapsed() < CLOSE_TIMEOUT) {
                Self::retry_later(&request.queue, identifier);
                return;
            }
        }
        let request = requests.pop_front();
        match requests.front() {
            Some(next) => unsafe { peripheral.openL2CAPChannel(next.psm) },
            None => {
                self.requests.remove(&identifier);
            }
        }
        if let Some(request) = request {
            let result = result.and_then(|channel| {
                self.add(identifier, request.psm, channel, delegate, request.queue)
            });
            // If the caller has gone away then this drops the stream, which closes the channel
            let _ = request.response_tx.send(result);
        }
    }

    fn retry_later(queue: &DispatchQueue, identifier: String) {
        run_later(queue, RETRY_INTERVAL, move |state| {
            state.retry_open_l2cap_channel(&identifier);
        });
    }

    pub fn retry(&self, peripheral: &CBPeripheral, identifier: &str) {
        // There's no request if the peripheral disconnected
        let requests = self.requests.get(identifier);
        if let Some(request) = requests.and_then(|requests| requests.front()) {
            unsafe { peripheral.openL2CAPChannel(request.psm) };
        }
    }

    fn add(
        &mut self, identifier: String, psm: u16, channel: Retained<CBL2CAPChannel>,
        delegate: &CoreBluetoothDelegates, queue: DispatchRetained<DispatchQueue>,
    ) -> Result<Stream> {
        let streams = unsafe { (channel.inputStream(), channel.outputStream()) };
        let (Some(input), Some(output)) = streams else {
            return Err(Error::Other(anyhow::anyhow!(
                "L2CAP channel doesn't have any streams"
            )));
        };
        unsafe {
            input.setDelegate(Some(ProtocolObject::from_ref(delegate)));
            output.setDelegate(Some(ProtocolObject::from_ref(delegate)));
            read_stream(&input).set_dispatch_queue(Some(&queue));
            write_stream(&output).set_dispatch_queue(Some(&queue));
            input.open();
            output.open();
        }
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        let buffers = Arc::new(Buffers::default());
        self.channels.insert(
            id,
            Channel {
                id,
                queue: queue.clone(),
                identifier,
                psm,
                input,
                output,
                buffers: buffers.clone(),
                last_write: Cell::new(None),
                _channel: channel,
            },
        );
        Ok(BufferedStream::new(buffers, QueueDriver { queue, id }))
    }

    fn pump(&mut self, id: u32) {
        if self
            .channels
            .get(&id)
            .is_some_and(|channel| !channel.pump())
        {
            self.close(id);
        }
    }

    fn close(&mut self, id: u32) {
        if let Some(channel) = self.channels.remove(&id) {
            self.closed
                .retain(|_, closed| closed.elapsed() < CLOSE_TIMEOUT);
            let key = (channel.identifier.clone(), channel.psm);
            self.closed.insert(key, Instant::now());
        }
    }

    pub fn on_stream_event(&mut self, stream: &NSStream, event: NSStreamEvent) {
        let channel = self.channels.iter().find(|(_, channel)| channel.is(stream));
        let Some((&id, channel)) = channel else {
            return;
        };
        if event == NSStreamEvent::ErrorOccurred {
            channel.fail(stream);
            self.close(id);
        } else {
            self.pump(id);
        }
    }

    /// Ends everything relating to a peripheral that has disconnected.
    pub fn on_disconnected(&mut self, identifier: &str) {
        for request in self.requests.remove(identifier).unwrap_or_default() {
            let _ = request.response_tx.send(Err(Error::PeripheralUnreachable));
        }
        self.channels.retain(|_, channel| {
            let keep = channel.identifier != identifier;
            if !keep {
                // This collects anything that was received just before disconnecting
                channel.pump();
                channel
                    .buffers
                    .failed("The peripheral disconnected".to_string());
            }
            keep
        });
    }
}
