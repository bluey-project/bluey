use core::ops::Deref;

use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::convert::TryInto;
use std::future::Future;
use std::sync::atomic::{AtomicIsize, AtomicU32, Ordering};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::RwLock as StdRwLock;
use std::time::Duration;

use async_trait::async_trait;
use dashmap::DashMap;
use futures::{pin_mut, stream, Stream, StreamExt};

use log::{debug, error, info, trace, warn};
use tokio::sync::Mutex;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::BroadcastStream;

use uuid::Uuid;

use super::bearer::{Bearers, Bus};
use crate::characteristic::{CharacteristicProperties, WriteType};
use crate::l2cap::{BackendL2capStream, L2capSecurity};
use crate::session::{BackendSession, Filter, SessionConfig};
use crate::{
    linux, try_u64_from_mac48_str, Address, AddressType, BackendEvent, BackendPeripheralProperty,
    CharacteristicHandle, DescriptorHandle, Error, GattError, PeripheralHandle, Result,
    ServiceHandle, MAC,
};
use anyhow::anyhow;
use bluer::{Adapter, AdapterEvent, Device, DeviceEvent};

impl From<bluer::Error> for Error {
    fn from(value: bluer::Error) -> Self {
        match value.kind {
            bluer::ErrorKind::AlreadyConnected => Error::InvalidStateReference,
            bluer::ErrorKind::NotReady => Error::PeripheralUnreachable,
            bluer::ErrorKind::NotAuthorized => Error::PeripheralAccessDenied,
            bluer::ErrorKind::NotPermitted => Error::PeripheralAccessDenied,
            bluer::ErrorKind::NotSupported => Error::Unsupported,
            _ => Error::Other(anyhow::anyhow!(value)),
        }
    }
}

/// Maps an error from a GATT operation.
///
/// BlueZ uses the same error for anything that isn't permitted. `refused` is what to
/// report if the message doesn't have a more specific reason.
fn map_gatt_error(err: bluer::Error, refused: GattError) -> Error {
    let message = err.message.to_lowercase();
    match err.kind {
        bluer::ErrorKind::NotPermitted if message.contains("paired") => {
            GattError::InsufficientAuthentication.into()
        }
        bluer::ErrorKind::NotPermitted => refused.into(),
        bluer::ErrorKind::NotAuthorized => GattError::InsufficientAuthorization.into(),
        bluer::ErrorKind::NotSupported => GattError::Unsupported.into(),
        bluer::ErrorKind::ServicesUnresolved => Error::PeripheralUnreachable,
        _ if message.contains("not connected") => Error::PeripheralUnreachable,
        _ => err.into(),
    }
}

/// A task that's stopped when dropped
#[derive(Debug)]
struct Task(JoinHandle<()>);

impl Task {
    async fn stop(mut self) {
        self.0.abort();
        let _ = (&mut self.0).await;
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Debug, Clone)]
pub(crate) struct LinuxSession {
    inner: Arc<LinuxSessionInner>,
}

#[derive(Debug)]
pub(crate) struct LinuxSessionInner {
    backend_bus: mpsc::UnboundedSender<BackendEvent>,
    session: bluer::Session,
    bus: Bus,
    adapter: Adapter,
    device_scanner_task: Mutex<Option<(JoinHandle<()>, watch::Sender<()>)>>,
    peripherals_by_mac: DashMap<u64, PeripheralHandle>,
    peripherals_by_handle: DashMap<PeripheralHandle, LinuxPeripheral>,
    next_handle: AtomicU32,
}

#[derive(Clone, Debug)]
struct LinuxPeripheral {
    address: bluer::Address,
    peripheral_handle: PeripheralHandle,
    device: Device,
    bearers: Bearers,
    inner: Arc<StdRwLock<LinuxPeripheralInner>>,
    link: Arc<LinuxLink>,
}

/// Tracks the connection to a peripheral. None of the `StdMutex`es are held across an await.
#[derive(Debug)]
struct LinuxLink {
    // Serializes connection attempts, since BlueZ fails overlapping ones
    connecting: Mutex<()>,

    // Serializes GATT operations, since BlueZ fails overlapping writes
    operation: Mutex<()>,

    // Changes for each disconnect, including when a connection attempt is cancelled
    disconnects: watch::Sender<u32>,

    // Waits for the peripheral to disconnect. This is only set while connected.
    monitor: StdMutex<Option<Task>>,

    // Dropping one of these stops notifications
    subscriptions: StdMutex<HashMap<CharacteristicHandle, Task>>,
}

impl LinuxLink {
    fn new() -> Self {
        Self {
            connecting: Mutex::new(()),
            operation: Mutex::new(()),
            disconnects: watch::channel(0).0,
            monitor: StdMutex::new(None),
            subscriptions: StdMutex::new(HashMap::new()),
        }
    }

    fn is_connected(&self) -> bool {
        self.monitor.lock().unwrap().is_some()
    }

    /// Runs a future, giving up if the peripheral disconnects
    async fn until_disconnected<T>(&self, future: impl Future<Output = T>) -> Option<T> {
        let mut disconnects = self.disconnects.subscribe();
        tokio::select! {
            result = future => Some(result),
            _ = disconnects.changed() => None,
        }
    }
}

impl LinuxPeripheral {
    /// Performs a GATT operation once any others have finished
    async fn gatt_operation<T>(
        &self, refused: GattError, operation: impl Future<Output = bluer::Result<T>>,
    ) -> Result<T> {
        if !self.link.is_connected() {
            return Err(Error::PeripheralUnreachable);
        }
        self.link
            .until_disconnected(async {
                let _guard = self.link.operation.lock().await;
                operation.await
            })
            .await
            .ok_or(Error::PeripheralUnreachable)?
            .map_err(|err| map_gatt_error(err, refused))
    }

    fn characteristic(
        &self, handle: CharacteristicHandle,
    ) -> Result<bluer::gatt::remote::Characteristic> {
        let inner = self.inner.read().unwrap();
        let characteristic = inner.gatt_characteristics.get(&handle);
        characteristic
            .map(|characteristic| characteristic.clone())
            .ok_or(Error::InvalidStateReference)
    }

    fn descriptor(&self, handle: DescriptorHandle) -> Result<bluer::gatt::remote::Descriptor> {
        let inner = self.inner.read().unwrap();
        let descriptor = inner.gatt_descriptors.get(&handle);
        descriptor
            .map(|descriptor| descriptor.clone())
            .ok_or(Error::InvalidStateReference)
    }

    fn service(&self, handle: ServiceHandle) -> Result<bluer::gatt::remote::Service> {
        let inner = self.inner.read().unwrap();
        let service = inner.gatt_services.get(&handle);
        service
            .map(|service| service.clone())
            .ok_or(Error::InvalidStateReference)
    }
}

fn connection_cancelled() -> Error {
    Error::Other(anyhow!("Connection request was cancelled"))
}

/// Connects to a peripheral, unless there's a disconnect after `disconnects` was created.
async fn connect(
    peripheral: LinuxPeripheral, backend_bus: mpsc::UnboundedSender<BackendEvent>,
    disconnects: watch::Receiver<u32>,
) -> Result<()> {
    let is_cancelled = || disconnects.has_changed().unwrap_or(true);
    let link = &peripheral.link;
    let peripheral_handle = peripheral.peripheral_handle;

    // Later attempts wait for this one to finish, even if it was cancelled
    let _guard = link.connecting.lock().await;
    if is_cancelled() {
        return Err(connection_cancelled());
    }
    if link.is_connected() {
        return Ok(());
    }

    // Start listening first so that we can't miss a disconnect
    let mut events = Box::pin(peripheral.device.events().await?);
    let mut le_events = peripheral.bearers.watch().await?;
    if is_cancelled() {
        return Err(connection_cancelled());
    }
    let result = {
        let connect = peripheral.bearers.connect();
        pin_mut!(connect);
        loop {
            tokio::select! {
                result = &mut connect => match result {
                    Err(err) if err.kind == bluer::ErrorKind::AlreadyConnected => break Ok(()),
                    // BlueZ forgets unpaired devices soon after they disconnect, and as soon as
                    // an attempt is cancelled. They need to be found by scanning again.
                    Err(err) if err.kind == bluer::ErrorKind::NotFound => {
                        break Err(Error::PeripheralUnreachable);
                    }
                    result => break result.map_err(Error::from),
                },
                // BlueZ never replies if it forgets the device while trying to connect
                event = events.next() => if event.is_none() {
                    break Err(Error::PeripheralUnreachable);
                },
            }
        }
    };
    if is_cancelled() {
        // BlueZ might have been asked to disconnect before it was asked to connect
        if result.is_ok() {
            if let Err(err) = peripheral.bearers.disconnect().await {
                debug!("Ignoring error while cancelling connection: {err}");
            }
        }
        return Err(connection_cancelled());
    }
    result?;

    // This doesn't keep the peripheral alive, since that's what owns the task
    let weak_link = Arc::downgrade(&peripheral.link);
    let weak_inner = Arc::downgrade(&peripheral.inner);
    let monitor_bus = backend_bus.clone();
    let mut monitor = link.monitor.lock().unwrap();
    *monitor = Some(Task(tokio::spawn(async move {
        let device_disconnected = async {
            while let Some(event) = events.next().await {
                let DeviceEvent::PropertyChanged(property) = event;
                if matches!(property, bluer::DeviceProperty::Connected(false)) {
                    break;
                }
            }
        };
        tokio::select! {
            _ = device_disconnected => {}
            _ = le_events.disconnected() => {}
        }
        if let (Some(link), Some(inner)) = (weak_link.upgrade(), weak_inner.upgrade()) {
            on_disconnected(peripheral_handle, &link, &inner, &monitor_bus);
        }
    })));
    let _ = backend_bus.send(BackendEvent::PeripheralConnected { peripheral_handle });
    Ok(())
}

/// Updates our state after a disconnect, and cancels anything that was in progress.
fn on_disconnected(
    peripheral_handle: PeripheralHandle, link: &LinuxLink, inner: &StdRwLock<LinuxPeripheralInner>,
    backend_bus: &mpsc::UnboundedSender<BackendEvent>,
) {
    let monitor = link.monitor.lock().unwrap().take();
    let subscriptions = std::mem::take(&mut *link.subscriptions.lock().unwrap());
    {
        let inner = inner.read().unwrap();
        inner.gatt_services.clear();
        inner.gatt_characteristics.clear();
        inner.gatt_descriptors.clear();
    }
    link.disconnects.send_modify(|count| *count += 1);
    drop(subscriptions);
    if monitor.is_some() {
        let _ = backend_bus.send(BackendEvent::PeripheralDisconnected {
            peripheral_handle,
            error: None,
        });
    }
}

#[derive(Debug)]
struct LinuxPeripheralInner {
    gatt_services: DashMap<ServiceHandle, bluer::gatt::remote::Service>,
    gatt_characteristics: DashMap<CharacteristicHandle, bluer::gatt::remote::Characteristic>,
    gatt_descriptors: DashMap<DescriptorHandle, bluer::gatt::remote::Descriptor>,
}

impl Deref for LinuxSession {
    type Target = Arc<LinuxSessionInner>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl LinuxSession {
    pub async fn new(
        config: &SessionConfig<'_>, backend_bus: mpsc::UnboundedSender<BackendEvent>,
    ) -> Result<Self> {
        let session = bluer::Session::new().await.map_err(|e| {
            Error::Unavailable(crate::State::Unknown(Some(format!(
                "Failed to connect to Bluetooth daemon: {}",
                e
            ))))
        })?;
        let adapter = session.default_adapter().await.map_err(|e| {
            Error::Unavailable(crate::State::Unsupported(Some(format!(
                "Failed to get default adapter: {}",
                e
            ))))
        })?;
        adapter.set_powered(true).await.map_err(|e| {
            Error::Unavailable(crate::State::Unsupported(Some(format!(
                "Failed to power on adapter: {}",
                e
            ))))
        })?;

        let bus = Bus::open()?;

        Ok(LinuxSession {
            inner: Arc::new(LinuxSessionInner {
                backend_bus,
                session,
                bus,
                adapter,
                device_scanner_task: Mutex::new(None),
                peripherals_by_mac: DashMap::new(),
                peripherals_by_handle: DashMap::new(),
                next_handle: AtomicU32::new(1),
            }),
        })
    }

    fn peripheral_from_mac(&self, address: u64) -> Result<PeripheralHandle> {
        match self.inner.peripherals_by_mac.get(&address) {
            None => {
                let mut addr_bytes = [0u8; 6];
                addr_bytes.copy_from_slice(&address.to_le_bytes()[0..6]);
                let bluer_addr = bluer::Address::new(addr_bytes);

                let device = self.inner.adapter.device(bluer_addr)?;
                let backend_bus = self.inner.backend_bus.clone();

                let peripheral_id = self.inner.next_handle.fetch_add(1, Ordering::SeqCst);
                let peripheral_handle = PeripheralHandle(peripheral_id);

                let linux_peripheral = LinuxPeripheral {
                    address: bluer_addr,
                    peripheral_handle,
                    device,
                    bearers: Bearers::new(
                        self.inner.bus.clone(),
                        self.inner.adapter.name(),
                        bluer_addr,
                    ),
                    inner: Arc::new(StdRwLock::new(LinuxPeripheralInner {
                        gatt_services: DashMap::new(),
                        gatt_characteristics: DashMap::new(),
                        gatt_descriptors: DashMap::new(),
                    })),
                    link: Arc::new(LinuxLink::new()),
                };
                self.inner
                    .peripherals_by_mac
                    .insert(address, peripheral_handle);
                self.inner
                    .peripherals_by_handle
                    .insert(peripheral_handle, linux_peripheral);

                let _ = backend_bus.send(BackendEvent::PeripheralFound { peripheral_handle });

                let _ = backend_bus.send(BackendEvent::PeripheralPropertySet {
                    peripheral_handle,
                    property: BackendPeripheralProperty::Address(Address::MAC(MAC(address))),
                });

                Ok(peripheral_handle)
            }
            Some(peripheral_handle) => Ok(*peripheral_handle.value()),
        }
    }

    fn linux_peripheral_from_handle(
        &self, peripheral_handle: PeripheralHandle,
    ) -> Result<LinuxPeripheral> {
        match self.inner.peripherals_by_handle.get(&peripheral_handle) {
            Some(p) => Ok(p.clone()),
            None => {
                log::error!(
                    "Spurious request with unknown peripheral handle {:?}",
                    peripheral_handle
                );
                Err(Error::InvalidStateReference)
            }
        }
    }

    async fn update_all_properties(
        &self, peripheral_handle: PeripheralHandle, device: &Device,
    ) -> Result<()> {
        let backend_bus = self.inner.backend_bus.clone();

        let address_type = match device.address_type().await {
            Ok(bluer::AddressType::LePublic) => Some(AddressType::PublicMAC),
            Ok(bluer::AddressType::LeRandom) => Some(AddressType::RandomMAC),
            _ => None,
        };
        if let Some(address_type) = address_type {
            let _ = backend_bus.send(BackendEvent::PeripheralPropertySet {
                peripheral_handle,
                property: BackendPeripheralProperty::AddressType(address_type),
            });
        }
        if let Ok(Some(name)) = device.name().await {
            let _ = backend_bus.send(BackendEvent::PeripheralPropertySet {
                peripheral_handle,
                property: BackendPeripheralProperty::Name(name),
            });
        }
        if let Ok(Some(rssi)) = device.rssi().await {
            let _ = backend_bus.send(BackendEvent::PeripheralPropertySet {
                peripheral_handle,
                property: BackendPeripheralProperty::Rssi(rssi),
            });
        }
        if let Ok(Some(tx_power)) = device.tx_power().await {
            let _ = backend_bus.send(BackendEvent::PeripheralPropertySet {
                peripheral_handle,
                property: BackendPeripheralProperty::TxPower(tx_power),
            });
        }
        if let Ok(Some(uuids)) = device.uuids().await {
            let _ = backend_bus.send(BackendEvent::PeripheralPropertySet {
                peripheral_handle,
                property: BackendPeripheralProperty::ServiceIds(uuids.into_iter().collect()),
            });
        }
        if let Ok(Some(manufacturer_data)) = device.manufacturer_data().await {
            let _ = backend_bus.send(BackendEvent::PeripheralPropertySet {
                peripheral_handle,
                property: BackendPeripheralProperty::ManufacturerData(manufacturer_data),
            });
        }
        if let Ok(Some(service_data)) = device.service_data().await {
            let _ = backend_bus.send(BackendEvent::PeripheralPropertySet {
                peripheral_handle,
                property: BackendPeripheralProperty::ServiceData(service_data),
            });
        }

        Ok(())
    }
}

#[async_trait]
impl BackendSession for LinuxSession {
    fn supports_scanning(&self) -> bool {
        true
    }
    fn supports_select_peripheral(&self) -> bool {
        false
    }
    fn supports_declare_peripheral(&self) -> bool {
        true
    }
    fn supports_l2cap(&self) -> bool {
        true
    }
    fn has_scan_permission(&self) -> bool {
        true // Linux doesn't require explicit scan permissions
    }
    fn has_connect_permission(&self) -> bool {
        true // Linux doesn't require explicit connect permissions
    }

    async fn start_scanning(&self, filter: &Filter) -> Result<()> {
        let mut guard = self.device_scanner_task.lock().await;
        if guard.is_some() {
            return Err(Error::Other(anyhow!("Scanning already in progress")));
        }

        let bluer_filter = bluer::DiscoveryFilter {
            uuids: filter.service_uuids.clone(),
            ..Default::default()
        };
        self.inner
            .adapter
            .set_discovery_filter(bluer_filter)
            .await?;

        let (tx, mut rx) = watch::channel(());

        let session = self.clone();
        log::debug!("Starting device scanner task");
        let task = tokio::spawn(async move {
            let mut back_off = 1u64;

            loop {
                tokio::select! {
                    _ = rx.changed() => {
                        debug!("Scan task cancelled");
                        break;
                    }
                    res = session.adapter.discover_devices_with_changes() => {
                        match res {
                            Ok(mut discovery_stream) => {
                                back_off = 1;
                                loop {
                                    tokio::select! {
                                        _ = rx.changed() => {
                                            debug!("Scan task cancelled during discovery");
                                            return;
                                        }
                                        event = discovery_stream.next() => {
                                            match event {
                                                Some(AdapterEvent::DeviceAdded(addr)) => {
                                                    log::debug!("Device added: {}", addr);
                                                    let mut addr_bytes = [0u8; 8];
                                                    addr_bytes[0..6].copy_from_slice(&addr.0);
                                                    let mac = u64::from_le_bytes(addr_bytes);
                                                    if let Ok(ph) = session.peripheral_from_mac(mac) {
                                                        if let Ok(device) = session.adapter.device(addr) {
                                                            let session_clone = session.clone();
                                                            tokio::spawn(async move {
                                                                if let Err(e) = session_clone.update_all_properties(ph, &device).await {
                                                                    warn!("Failed to update properties for device {}: {}", addr, e);
                                                                }
                                                            });
                                                        }
                                                    }
                                                },
                                                Some(AdapterEvent::DeviceRemoved(addr)) => {
                                                    log::debug!("Device removed: {} - TODO", addr);
                                                    // TODO
                                                },
                                                Some(AdapterEvent::PropertyChanged(prop)) => {
                                                    log::debug!("Property changed: {:?} - TODO", prop);
                                                    // TODO
                                                }
                                                None => {
                                                    debug!("Discovery stream ended");
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }
                            },
                            Err(err) => {
                                error!("Failed to start discovery: {}", err);
                                tokio::time::sleep(Duration::from_secs(back_off)).await;
                                back_off = u64::min(back_off * 2, 16);
                            }
                        }
                    }
                }
            }
        });

        *guard = Some((task, tx));
        Ok(())
    }

    async fn stop_scanning(&self) -> Result<()> {
        let mut guard = self.device_scanner_task.lock().await;
        if let Some((task, cancel)) = guard.take() {
            let _ = cancel.send(());
            task.await.ok();
        }
        Ok(())
    }

    async fn select_peripheral(&self, filter: &Filter) -> Result<()> {
        Err(Error::Unsupported)
    }

    fn declare_peripheral(&self, address: Address, name: String) -> Result<PeripheralHandle> {
        let mac = match address {
            Address::MAC(MAC(mac)) => mac,
            Address::String(address_str) => match try_u64_from_mac48_str(&address_str) {
                Some(mac) => mac,
                None => {
                    return Err(Error::Other(anyhow!(
                        "Unsupported device address format: {}",
                        address_str
                    )))
                }
            },
            _ => {
                return Err(Error::Other(anyhow!(
                    "Unsupported device address format: {:?}",
                    address
                )))
            }
        };

        let peripheral_handle = self.peripheral_from_mac(mac)?;
        let _ = self
            .inner
            .backend_bus
            .send(BackendEvent::PeripheralPropertySet {
                peripheral_handle,
                property: BackendPeripheralProperty::Name(name.to_string()),
            });

        Ok(peripheral_handle)
    }

    async fn peripheral_connect(&self, peripheral_handle: PeripheralHandle) -> Result<()> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        let mut disconnects = peripheral.link.disconnects.subscribe();
        // This is a separate task so that it can clean up after being cancelled
        let attempt = tokio::spawn(connect(
            peripheral,
            self.backend_bus.clone(),
            disconnects.clone(),
        ));
        tokio::select! {
            result = attempt => result.map_err(|err| Error::Other(anyhow!(err)))?,
            _ = disconnects.changed() => Err(connection_cancelled()),
        }
    }
    async fn peripheral_disconnect(&self, peripheral_handle: PeripheralHandle) -> Result<()> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        // Cancel anything in progress first, including a connection attempt that hasn't reached
        // BlueZ yet.
        peripheral.link.disconnects.send_modify(|count| *count += 1);
        let result = peripheral.bearers.disconnect().await;
        if let Err(err) = result {
            // BlueZ returns an error if there wasn't a connection
            if peripheral.bearers.is_connected().await {
                return Err(err.into());
            }
            debug!("Ignoring error while disconnecting: {err}");
        }
        on_disconnected(
            peripheral_handle,
            &peripheral.link,
            &peripheral.inner,
            &self.backend_bus,
        );
        Ok(())
    }
    fn peripheral_drop_gatt_state(&self, peripheral_handle: PeripheralHandle) {
        let Ok(peripheral) = self.linux_peripheral_from_handle(peripheral_handle) else {
            return;
        };
        if !peripheral.link.is_connected() {
            return;
        }
        on_disconnected(
            peripheral_handle,
            &peripheral.link,
            &peripheral.inner,
            &self.backend_bus,
        );
        // This can be called while dropping a peripheral, which might not be from async code
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move {
                    if let Err(err) = peripheral.bearers.disconnect().await {
                        warn!("Failed to disconnect from dropped peripheral: {err}");
                    }
                });
            }
            Err(_) => warn!("Can't disconnect from peripheral dropped outside of a Tokio runtime"),
        }
    }

    async fn peripheral_read_rssi(&self, peripheral_handle: PeripheralHandle) -> Result<i16> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        // BlueZ only knows the RSSI of devices that it has recently seen advertising, which
        // usually excludes connected devices.
        peripheral.device.rssi().await?.ok_or(Error::Unsupported)
    }

    async fn peripheral_open_l2cap_channel(
        &self, peripheral_handle: PeripheralHandle, psm: u16, security: L2capSecurity,
    ) -> Result<Box<dyn BackendL2capStream>> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        if !peripheral.link.is_connected() {
            return Err(Error::PeripheralUnreachable);
        }
        let open = super::l2cap::open(&self.adapter, &peripheral.device, psm, security);
        let stream = peripheral
            .link
            .until_disconnected(open)
            .await
            .ok_or(Error::PeripheralUnreachable)??;
        Ok(Box::new(stream))
    }

    async fn peripheral_discover_gatt_services(
        &self, peripheral_handle: PeripheralHandle, of_interest_hint: Option<Vec<Uuid>>,
    ) -> Result<()> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        let services = peripheral
            .gatt_operation(GattError::Unsupported, async {
                let mut services = vec![];
                for service in peripheral.device.services().await? {
                    services.push((service.uuid().await?, service.primary().await?, service));
                }
                Ok(services)
            })
            .await?;
        for (uuid, is_primary, service) in services {
            let service_handle = ServiceHandle(service.id() as u32);
            peripheral
                .inner
                .read()
                .unwrap()
                .gatt_services
                .insert(service_handle, service);
            if !is_primary {
                continue;
            }
            let _ = self.backend_bus.send(BackendEvent::GattService {
                peripheral_handle,
                service_handle,
                uuid,
            });
        }
        let _ = self.backend_bus.send(BackendEvent::GattServicesComplete {
            peripheral_handle,
            error: None,
        });
        Ok(())
    }
    async fn gatt_service_discover_includes(
        &self, peripheral_handle: PeripheralHandle, service_handle: ServiceHandle,
    ) -> Result<()> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        let service = peripheral.service(service_handle)?;
        let included = peripheral
            .gatt_operation(GattError::Unsupported, async {
                // BlueZ leaves this property out if there aren't any
                let ids = service.includes().await.unwrap_or_else(|err| {
                    debug!("No included services: {err}");
                    vec![]
                });
                let mut included = vec![];
                for id in ids {
                    let service = peripheral.device.service(id).await?;
                    included.push((service.uuid().await?, service));
                }
                Ok(included)
            })
            .await?;
        for (uuid, service) in included {
            let included_service_handle = ServiceHandle(service.id() as u32);
            peripheral
                .inner
                .read()
                .unwrap()
                .gatt_services
                .insert(included_service_handle, service);
            let _ = self.backend_bus.send(BackendEvent::GattIncludedService {
                peripheral_handle,
                parent_service_handle: service_handle,
                included_service_handle,
                uuid,
            });
        }
        let _ = self
            .backend_bus
            .send(BackendEvent::GattIncludedServicesComplete {
                peripheral_handle,
                service_handle,
                error: None,
            });
        Ok(())
    }
    async fn gatt_service_discover_characteristics(
        &self, peripheral_handle: PeripheralHandle, service_handle: ServiceHandle,
    ) -> Result<()> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        log::debug!(
            "Discovering characteristics for service {:?} on peripheral {:?}",
            service_handle,
            peripheral_handle
        );
        let service = peripheral.service(service_handle)?;
        log::debug!("Service: {:?}", service);

        let characteristics = peripheral
            .gatt_operation(GattError::Unsupported, async {
                let mut characteristics = vec![];
                for char in service.characteristics().await? {
                    characteristics.push((char.uuid().await?, char.flags().await?, char));
                }
                Ok(characteristics)
            })
            .await?;
        for (uuid, flags, char) in characteristics {
            let properties = flags.into();
            let characteristic_handle = CharacteristicHandle(char.id() as u32);
            peripheral
                .inner
                .read()
                .unwrap()
                .gatt_characteristics
                .insert(characteristic_handle, char);
            let _ = self.backend_bus.send(BackendEvent::GattCharacteristic {
                peripheral_handle,
                service_handle,
                characteristic_handle,
                uuid,
                properties,
            });
        }
        let _ = self
            .backend_bus
            .send(BackendEvent::GattCharacteristicsComplete {
                peripheral_handle,
                service_handle,
                error: None,
            });
        Ok(())
    }

    async fn gatt_characteristic_read(
        &self, peripheral_handle: PeripheralHandle, service_handle: ServiceHandle,
        characteristic_handle: CharacteristicHandle, cache_mode: crate::CacheMode,
    ) -> Result<Vec<u8>> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        let characteristic = peripheral.characteristic(characteristic_handle)?;
        peripheral
            .gatt_operation(GattError::ReadNotPermitted, characteristic.read())
            .await
    }

    async fn gatt_characteristic_write(
        &self, peripheral_handle: PeripheralHandle, service_handle: ServiceHandle,
        characteristic_handle: CharacteristicHandle, write_type: crate::characteristic::WriteType,
        data: &[u8],
    ) -> Result<()> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        let characteristic = peripheral.characteristic(characteristic_handle)?;
        let write_req = bluer::gatt::remote::CharacteristicWriteRequest {
            op_type: match write_type {
                WriteType::WithResponse => bluer::gatt::WriteOp::Request,
                WriteType::WithoutResponse => bluer::gatt::WriteOp::Command,
            },
            ..Default::default()
        };
        peripheral
            .gatt_operation(
                GattError::WriteNotPermitted,
                characteristic.write_ext(data, &write_req),
            )
            .await
    }

    async fn gatt_characteristic_subscribe(
        &self, peripheral_handle: PeripheralHandle, service_handle: ServiceHandle,
        characteristic_handle: CharacteristicHandle,
    ) -> Result<()> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        let characteristic = peripheral.characteristic(characteristic_handle)?;
        peripheral
            .gatt_operation(GattError::Unsupported, async {
                let subscriptions = &peripheral.link.subscriptions;
                if subscriptions
                    .lock()
                    .unwrap()
                    .contains_key(&characteristic_handle)
                {
                    return Ok(());
                }
                let notify_stream = characteristic.notify().await?;
                let backend_bus = self.backend_bus.clone();
                let task = Task(tokio::spawn(async move {
                    pin_mut!(notify_stream);
                    while let Some(value) = notify_stream.next().await {
                        let _ = backend_bus.send(BackendEvent::GattCharacteristicNotify {
                            peripheral_handle,
                            service_handle,
                            characteristic_handle,
                            value,
                        });
                    }
                }));
                subscriptions
                    .lock()
                    .unwrap()
                    .insert(characteristic_handle, task);
                Ok(())
            })
            .await
    }

    async fn gatt_characteristic_unsubscribe(
        &self, peripheral_handle: PeripheralHandle, _service_handle: ServiceHandle,
        characteristic_handle: CharacteristicHandle,
    ) -> Result<()> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        peripheral
            .gatt_operation(GattError::Unsupported, async {
                let task = peripheral
                    .link
                    .subscriptions
                    .lock()
                    .unwrap()
                    .remove(&characteristic_handle);
                // Dropping the stream of values tells BlueZ to stop notifications
                if let Some(task) = task {
                    task.stop().await;
                }
                Ok(())
            })
            .await
    }

    async fn gatt_characteristic_discover_descriptors(
        &self, peripheral_handle: PeripheralHandle, service_handle: ServiceHandle,
        characteristic_handle: CharacteristicHandle,
    ) -> Result<()> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        let characteristic = peripheral.characteristic(characteristic_handle)?;
        let descriptors = peripheral
            .gatt_operation(GattError::Unsupported, async {
                let mut descriptors = vec![];
                for desc in characteristic.descriptors().await? {
                    descriptors.push((desc.uuid().await?, desc));
                }
                Ok(descriptors)
            })
            .await?;
        for (uuid, desc) in descriptors {
            let descriptor_handle = DescriptorHandle(desc.id() as u32);
            peripheral
                .inner
                .read()
                .unwrap()
                .gatt_descriptors
                .insert(descriptor_handle, desc);
            let _ = self.backend_bus.send(BackendEvent::GattDescriptor {
                peripheral_handle,
                service_handle,
                characteristic_handle,
                descriptor_handle,
                uuid,
            });
        }
        let _ = self
            .backend_bus
            .send(BackendEvent::GattDescriptorsComplete {
                peripheral_handle,
                service_handle,
                characteristic_handle,
                error: None,
            });
        Ok(())
    }

    async fn gatt_descriptor_read(
        &self, peripheral_handle: PeripheralHandle, service_handle: ServiceHandle,
        characteristic_handle: CharacteristicHandle, descriptor_handle: DescriptorHandle,
        cache_mode: crate::CacheMode,
    ) -> Result<Vec<u8>> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        let descriptor = peripheral.descriptor(descriptor_handle)?;
        peripheral
            .gatt_operation(GattError::ReadNotPermitted, descriptor.read())
            .await
    }
    async fn gatt_descriptor_write(
        &self, peripheral_handle: PeripheralHandle, service_handle: ServiceHandle,
        characteristic_handle: CharacteristicHandle, descriptor_handle: DescriptorHandle,
        data: &[u8],
    ) -> Result<()> {
        let peripheral = self.linux_peripheral_from_handle(peripheral_handle)?;
        let descriptor = peripheral.descriptor(descriptor_handle)?;
        peripheral
            .gatt_operation(GattError::WriteNotPermitted, descriptor.write(data))
            .await
    }

    fn flush(&self, id: u32) -> Result<()> {
        let _ = self.backend_bus.send(BackendEvent::Flush(id));
        Ok(())
    }
}

impl From<bluer::gatt::CharacteristicFlags> for CharacteristicProperties {
    fn from(flags: bluer::gatt::CharacteristicFlags) -> Self {
        let mut props = CharacteristicProperties::NONE;
        if flags.broadcast {
            props |= CharacteristicProperties::BROADCAST;
        }
        if flags.read {
            props |= CharacteristicProperties::READ;
        }
        if flags.write_without_response {
            props |= CharacteristicProperties::WRITE_WITHOUT_RESPONSE;
        }
        if flags.write {
            props |= CharacteristicProperties::WRITE;
        }
        if flags.notify {
            props |= CharacteristicProperties::NOTIFY;
        }
        if flags.indicate {
            props |= CharacteristicProperties::INDICATE;
        }
        if flags.authenticated_signed_writes {
            props |= CharacteristicProperties::AUTHENTICATED_SIGNED_WRITES;
        }
        if flags.extended_properties {
            props |= CharacteristicProperties::EXTENDED_PROPERTIES;
        }
        if flags.reliable_write {
            props |= CharacteristicProperties::RELIABLE_WRITES;
        }
        if flags.writable_auxiliaries {
            props |= CharacteristicProperties::WRITABLE_AUXILIARIES;
        }
        props
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(kind: bluer::ErrorKind, message: &str) -> Error {
        let err = bluer::Error {
            kind,
            message: message.to_string(),
        };
        map_gatt_error(err, GattError::ReadNotPermitted)
    }

    #[test]
    fn gatt_errors_keep_their_meaning() {
        use bluer::ErrorKind::*;
        assert!(matches!(
            map(NotPermitted, "Read not permitted"),
            Error::PeripheralGattProtocolError(GattError::ReadNotPermitted)
        ));
        assert!(matches!(
            map(NotPermitted, "Not paired"),
            Error::PeripheralGattProtocolError(GattError::InsufficientAuthentication)
        ));
        assert!(matches!(
            map(Failed, "Not connected"),
            Error::PeripheralUnreachable
        ));
        assert!(matches!(map(Failed, "Unlikely"), Error::Other(_)));
    }

    #[tokio::test]
    async fn disconnecting_ends_operations_and_subscriptions() {
        let (backend_bus, mut events) = mpsc::unbounded_channel();
        let link = LinuxLink::new();
        let inner = StdRwLock::new(LinuxPeripheralInner {
            gatt_services: DashMap::new(),
            gatt_characteristics: DashMap::new(),
            gatt_descriptors: DashMap::new(),
        });
        let (alive, mut dropped) = mpsc::unbounded_channel::<()>();
        *link.monitor.lock().unwrap() = Some(Task(tokio::spawn(std::future::pending())));
        let subscription = Task(tokio::spawn(async move {
            let _alive = alive;
            std::future::pending().await
        }));
        link.subscriptions
            .lock()
            .unwrap()
            .insert(CharacteristicHandle(1), subscription);

        let (operation, ()) = tokio::join!(
            link.until_disconnected(std::future::pending::<()>()),
            async { on_disconnected(PeripheralHandle(1), &link, &inner, &backend_bus) }
        );
        assert!(operation.is_none());
        assert!(!link.is_connected());
        assert!(dropped.recv().await.is_none());

        // Only the first of these is reported
        on_disconnected(PeripheralHandle(1), &link, &inner, &backend_bus);
        assert!(matches!(
            events.try_recv(),
            Ok(BackendEvent::PeripheralDisconnected { .. })
        ));
        assert!(events.try_recv().is_err());
    }
}
