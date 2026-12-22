use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use async_trait::async_trait;
use dashmap::DashMap;
use futures::future::{select, Either};
use js_sys::{DataView, JsString, Object, Promise, Uint8Array};
use tokio::sync::{mpsc, watch};
use wasm_bindgen::convert::FromWasmAbi;
use wasm_bindgen::prelude::*;
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::JsFuture;
use web_sys::{
    Bluetooth, BluetoothDevice, BluetoothLeScanFilterInit, BluetoothRemoteGattCharacteristic,
    BluetoothRemoteGattDescriptor, BluetoothRemoteGattServer, BluetoothRemoteGattService,
    DomException, EventTarget, RequestDeviceOptions,
};

use uuid::Uuid;

use crate::characteristic::{CharacteristicProperties, WriteType};
use crate::l2cap::{BackendL2capStream, L2capSecurity};
use crate::session::{BackendSession, Filter, SessionConfig};
use crate::{
    Address, BackendEvent, BackendPeripheralProperty, CharacteristicHandle, DescriptorHandle,
    Error, GattError, PeripheralHandle, Result, ServiceHandle,
};

/// A listener that's removed when dropped.
#[derive(Debug)]
struct EventListener {
    target: EventTarget,
    name: &'static str,
    closure: Closure<dyn FnMut(web_sys::Event)>,
}

impl EventListener {
    fn new(
        target: &EventTarget, name: &'static str, callback: impl FnMut(web_sys::Event) + 'static,
    ) -> Result<Self> {
        let closure = Closure::wrap(Box::new(callback) as Box<dyn FnMut(web_sys::Event)>);
        target.add_event_listener_with_callback(name, closure.as_ref().unchecked_ref())?;
        Ok(Self {
            target: target.clone(),
            name,
            closure,
        })
    }
}

impl Drop for EventListener {
    fn drop(&mut self) {
        let _ = self
            .target
            .remove_event_listener_with_callback(self.name, self.closure.as_ref().unchecked_ref());
    }
}

/// State that only lasts as long as a connection
#[derive(Debug, Default)]
struct Connection {
    is_connected: bool,
    services: HashMap<ServiceHandle, BluetoothRemoteGattService>,
    characteristics: HashMap<CharacteristicHandle, BluetoothRemoteGattCharacteristic>,
    descriptors: HashMap<DescriptorHandle, BluetoothRemoteGattDescriptor>,
    subscriptions: HashMap<CharacteristicHandle, EventListener>,
}

#[derive(Debug)]
struct Device {
    handle: PeripheralHandle,
    device: BluetoothDevice,
    backend_bus: mpsc::UnboundedSender<BackendEvent>,

    // There's only one thread, so waiting for a lock that's held by a suspended future would hang
    // the page. This must never be held across an await.
    connection: Mutex<Connection>,

    // Browsers reject overlapping GATT operations, so this makes them wait for each other. It's
    // an async lock, and isn't needed to connect or disconnect.
    operation: tokio::sync::Mutex<()>,

    // Browsers also fail overlapping attempts to connect
    connect: tokio::sync::Mutex<()>,

    // Changes each time the device disconnects, or a connection attempt is cancelled
    disconnects: watch::Sender<u32>,

    disconnect_listener: Mutex<Option<EventListener>>,
}

/// Safety: The web backend is only supported on the wasm32 target which is single-threaded.
#[cfg(target_arch = "wasm32")]
unsafe impl Send for Device {}
#[cfg(target_arch = "wasm32")]
unsafe impl Sync for Device {}

#[derive(Debug)]
pub(crate) struct WebSessionInner {
    backend_bus: mpsc::UnboundedSender<BackendEvent>,
    next_peripheral_handle: AtomicU32,
    next_attribute_handle: AtomicU32,
    devices: DashMap<PeripheralHandle, Arc<Device>>,
}

#[derive(Debug, Clone)]
pub(crate) struct WebSession {
    inner: Arc<WebSessionInner>,
}

impl From<JsValue> for Error {
    fn from(value: JsValue) -> Self {
        Error::Other(anyhow::anyhow!("JS Error: {:?}", value))
    }
}

fn exception_name(value: &JsValue) -> Option<String> {
    value.dyn_ref::<DomException>().map(|e| e.name())
}

/// Browsers report that there aren't any attributes as an error
fn empty_if_not_found<T>(result: std::result::Result<Vec<T>, JsValue>) -> Result<Vec<T>> {
    match result {
        Err(err) if exception_name(&err).as_deref() == Some("NotFoundError") => Ok(vec![]),
        result => result.map_err(|err| map_gatt_error(err, GattError::Unsupported)),
    }
}

/// `refused` is the error to report if the peripheral doesn't permit the operation.
fn map_gatt_error(value: JsValue, refused: GattError) -> Error {
    let Some(exception) = value.dyn_ref::<DomException>() else {
        return value.into();
    };
    log::debug!(
        "GATT operation failed: {}: {}",
        exception.name(),
        exception.message()
    );
    match exception.name().as_str() {
        // The specification has a single error for both of these, so the message is the only
        // way to tell them apart.
        "NotSupportedError" if { exception.message().to_lowercase().contains("not permitted") } => {
            refused.into()
        }
        // Chrome on macOS doesn't say why the peripheral returned an error
        "NotSupportedError" if exception.message().contains("unknown reason") => {
            GattError::GeneralFailure(exception.message()).into()
        }
        "NotSupportedError" => GattError::Unsupported.into(),
        "SecurityError" => Error::PeripheralAccessDenied,
        "InvalidStateError" => Error::InvalidStateReference,
        name => Error::Other(anyhow::anyhow!("{name}: {}", exception.message())),
    }
}

fn read_bytes(value: DataView) -> Vec<u8> {
    Uint8Array::new_with_byte_offset_and_length(
        &value.buffer(),
        value.byte_offset() as u32,
        value.byte_length() as u32,
    )
    .to_vec()
}

fn parse_uuid(uuid: &str) -> Uuid {
    Uuid::parse_str(uuid).unwrap_or_default()
}

/// Finds the handle for an object that was already discovered, or adds it.
fn index<H: Copy + Eq + std::hash::Hash, T: AsRef<JsValue>>(
    objects: &mut HashMap<H, T>, object: T, new_handle: impl FnOnce() -> H,
) -> H {
    let existing = objects
        .iter()
        .find(|(_, known)| Object::is((*known).as_ref(), object.as_ref()));
    if let Some((handle, _)) = existing {
        return *handle;
    }
    let handle = new_handle();
    objects.insert(handle, object);
    handle
}

impl Device {
    fn connection(&self) -> MutexGuard<'_, Connection> {
        self.connection.lock().unwrap()
    }

    fn server(&self) -> Result<BluetoothRemoteGattServer> {
        self.device.gatt().ok_or(Error::PeripheralAccessDenied)
    }

    fn service(&self, handle: ServiceHandle) -> Result<BluetoothRemoteGattService> {
        let connection = self.connection();
        let service = connection.services.get(&handle);
        service.cloned().ok_or(Error::InvalidStateReference)
    }

    fn characteristic(
        &self, handle: CharacteristicHandle,
    ) -> Result<BluetoothRemoteGattCharacteristic> {
        let connection = self.connection();
        let characteristic = connection.characteristics.get(&handle);
        characteristic.cloned().ok_or(Error::InvalidStateReference)
    }

    fn descriptor(&self, handle: DescriptorHandle) -> Result<BluetoothRemoteGattDescriptor> {
        let connection = self.connection();
        let descriptor = connection.descriptors.get(&handle);
        descriptor.cloned().ok_or(Error::InvalidStateReference)
    }

    /// Runs a future, giving up if the device disconnects
    async fn until_disconnected<T>(&self, future: impl Future<Output = T>) -> Option<T> {
        let mut disconnects = self.disconnects.subscribe();
        let future = std::pin::pin!(future);
        let disconnected = std::pin::pin!(disconnects.changed());
        match select(future, disconnected).await {
            Either::Left((result, _)) => Some(result),
            Either::Right(_) => None,
        }
    }

    /// Performs a GATT operation once any others have finished.
    async fn gatt_operation<T: FromWasmAbi + 'static>(
        &self, start: impl FnOnce() -> std::result::Result<Promise<T>, JsValue>,
    ) -> Result<std::result::Result<T, JsValue>> {
        if !self.connection().is_connected {
            return Err(Error::PeripheralUnreachable);
        }
        let operation = async {
            let _guard = self.operation.lock().await;
            JsFuture::from(start()?).await
        };
        self.until_disconnected(operation)
            .await
            // The operation can fail just before we're told about a disconnect
            .filter(|result| result.is_ok() || self.server().is_ok_and(|s| s.connected()))
            .ok_or(Error::PeripheralUnreachable)
    }

    /// Updates our state after a disconnect. This does nothing if already disconnected.
    fn on_disconnected(&self) {
        let connection = std::mem::take(&mut *self.connection());
        self.disconnects.send_modify(|count| *count += 1);
        if connection.is_connected {
            let _ = self.backend_bus.send(BackendEvent::PeripheralDisconnected {
                peripheral_handle: self.handle,
                error: None,
            });
        }
    }

    fn disconnect(&self) {
        // This also cancels a pending connection attempt
        if let Ok(server) = self.server() {
            server.disconnect();
        }
        self.on_disconnected();
    }
}

impl WebSession {
    pub fn new(
        _config: &SessionConfig<'_>, backend_bus: mpsc::UnboundedSender<BackendEvent>,
    ) -> Result<Self> {
        let inner = WebSessionInner {
            backend_bus,
            next_peripheral_handle: AtomicU32::new(1),
            next_attribute_handle: AtomicU32::new(1),
            devices: DashMap::new(),
        };

        Ok(WebSession {
            inner: Arc::new(inner),
        })
    }

    fn get_bluetooth_api() -> Result<Bluetooth> {
        let window = web_sys::window().ok_or(Error::Unsupported)?;
        window.navigator().bluetooth().ok_or(Error::Unsupported)
    }

    fn send(&self, event: BackendEvent) {
        let _ = self.inner.backend_bus.send(event);
    }

    fn new_attribute_handle(&self) -> u32 {
        self.inner
            .next_attribute_handle
            .fetch_add(1, Ordering::SeqCst)
    }

    // This doesn't return a reference into the map since that would hold a lock
    fn device(&self, peripheral_handle: PeripheralHandle) -> Result<Arc<Device>> {
        self.inner
            .devices
            .get(&peripheral_handle)
            .map(|device| device.clone())
            .ok_or(Error::InvalidStateReference)
    }

    fn device_from_js(&self, js_device: BluetoothDevice) -> Result<Arc<Device>> {
        let id = js_device.id();
        let known = self
            .inner
            .devices
            .iter()
            .find(|device| device.device.id() == id)
            .map(|device| device.clone());
        if let Some(device) = known {
            return Ok(device);
        }

        let peripheral_handle = PeripheralHandle(
            self.inner
                .next_peripheral_handle
                .fetch_add(1, Ordering::SeqCst),
        );
        let device = Arc::new(Device {
            handle: peripheral_handle,
            device: js_device,
            backend_bus: self.inner.backend_bus.clone(),
            connection: Mutex::new(Connection::default()),
            operation: tokio::sync::Mutex::new(()),
            connect: tokio::sync::Mutex::new(()),
            disconnects: watch::channel(0).0,
            disconnect_listener: Mutex::new(None),
        });
        let weak_device: Weak<Device> = Arc::downgrade(&device);
        let listener =
            EventListener::new(&device.device, "gattserverdisconnected", move |_event| {
                if let Some(device) = weak_device.upgrade() {
                    device.on_disconnected();
                }
            })?;
        *device.disconnect_listener.lock().unwrap() = Some(listener);
        self.inner.devices.insert(peripheral_handle, device.clone());

        self.send(BackendEvent::PeripheralFound { peripheral_handle });
        self.send(BackendEvent::PeripheralPropertySet {
            peripheral_handle,
            property: BackendPeripheralProperty::Address(Address::String(id)),
        });
        if let Some(name) = device.device.name() {
            self.send(BackendEvent::PeripheralPropertySet {
                peripheral_handle,
                property: BackendPeripheralProperty::Name(name),
            });
        }
        Ok(device)
    }
}

fn characteristic_properties(
    characteristic: &BluetoothRemoteGattCharacteristic,
) -> CharacteristicProperties {
    let from = characteristic.properties();
    let mut properties = CharacteristicProperties::NONE;
    for (is_set, property) in [
        (from.broadcast(), CharacteristicProperties::BROADCAST),
        (from.read(), CharacteristicProperties::READ),
        (
            from.write_without_response(),
            CharacteristicProperties::WRITE_WITHOUT_RESPONSE,
        ),
        (from.write(), CharacteristicProperties::WRITE),
        (from.notify(), CharacteristicProperties::NOTIFY),
        (from.indicate(), CharacteristicProperties::INDICATE),
        (
            from.authenticated_signed_writes(),
            CharacteristicProperties::AUTHENTICATED_SIGNED_WRITES,
        ),
        (
            from.reliable_write(),
            CharacteristicProperties::RELIABLE_WRITES,
        ),
        (
            from.writable_auxiliaries(),
            CharacteristicProperties::WRITABLE_AUXILIARIES,
        ),
    ] {
        properties.set(property, is_set);
    }
    properties
}

#[async_trait(?Send)]
impl BackendSession for WebSession {
    fn supports_scanning(&self) -> bool {
        false
    }
    fn supports_select_peripheral(&self) -> bool {
        true
    }
    fn supports_declare_peripheral(&self) -> bool {
        false
    }
    fn supports_l2cap(&self) -> bool {
        false
    }
    fn has_scan_permission(&self) -> bool {
        false // Web platform doesn't support scanning
    }

    fn has_connect_permission(&self) -> bool {
        // The browser grants access to each device via the picker.
        true
    }

    async fn start_scanning(&self, _filter: &Filter) -> Result<()> {
        Err(Error::Unsupported)
    }
    async fn stop_scanning(&self) -> Result<()> {
        Err(Error::Unsupported)
    }

    async fn select_peripheral(&self, filter: &Filter) -> Result<()> {
        let bluetooth = Self::get_bluetooth_api()?;

        let options = RequestDeviceOptions::new();
        if filter.service_uuids.is_empty() {
            options.set_accept_all_devices(true);
        } else {
            let filters = filter
                .service_uuids
                .iter()
                .map(|uuid| {
                    let scan_filter = BluetoothLeScanFilterInit::new();
                    scan_filter.set_services(&[uuid.to_string().into()]);
                    scan_filter
                })
                .collect::<Vec<_>>();
            options.set_filters(&filters);
        }
        let optional_services = filter
            .optional_service_uuids
            .iter()
            .map(|uuid| uuid.to_string().into())
            .collect::<Vec<JsString>>();
        options.set_optional_services(&optional_services);

        let js_device = match JsFuture::from(bluetooth.request_device(&options)).await {
            Ok(device) => device,
            Err(err) => {
                // Browsers use the same error if there's no Bluetooth adapter
                let cancelled = err.dyn_ref::<DomException>().is_some_and(|e| {
                    e.name() == "NotFoundError" && e.message().to_lowercase().contains("cancel")
                });
                if cancelled {
                    self.send(BackendEvent::PeripheralSelectionCancelled);
                    return Ok(());
                }
                return Err(err.into());
            }
        };

        let device = self.device_from_js(js_device)?;
        self.send(BackendEvent::PeripheralSelected {
            peripheral_handle: device.handle,
        });
        Ok(())
    }

    fn declare_peripheral(&self, _address: Address, _name: String) -> Result<PeripheralHandle> {
        Err(Error::Unsupported)
    }

    async fn peripheral_connect(&self, peripheral_handle: PeripheralHandle) -> Result<()> {
        let device = self.device(peripheral_handle)?;
        let server = device.server()?;
        let connect = async {
            let _guard = device.connect.lock().await;
            if device.connection().is_connected {
                return Ok(());
            }
            JsFuture::from(server.connect()).await?;
            device.connection().is_connected = true;
            self.send(BackendEvent::PeripheralConnected { peripheral_handle });
            Ok(())
        };
        match device.until_disconnected(connect).await {
            Some(Ok(())) => Ok(()),
            Some(Err(err)) if exception_name(&err).as_deref() != Some("AbortError") => {
                Err(map_gatt_error(err, GattError::Unsupported))
            }
            _ => Err(Error::Other(anyhow::anyhow!(
                "Connection request was cancelled"
            ))),
        }
    }

    async fn peripheral_disconnect(&self, peripheral_handle: PeripheralHandle) -> Result<()> {
        self.device(peripheral_handle)?.disconnect();
        Ok(())
    }

    fn peripheral_drop_gatt_state(&self, peripheral_handle: PeripheralHandle) {
        if let Ok(device) = self.device(peripheral_handle) {
            device.disconnect();
        }
    }

    async fn peripheral_read_rssi(&self, _peripheral_handle: PeripheralHandle) -> Result<i16> {
        // Web Bluetooth API doesn't provide RSSI reading after connection
        Err(Error::Unsupported)
    }

    async fn peripheral_open_l2cap_channel(
        &self, _peripheral_handle: PeripheralHandle, _psm: u16, _security: L2capSecurity,
    ) -> Result<Box<dyn BackendL2capStream>> {
        Err(Error::Unsupported)
    }

    async fn peripheral_discover_gatt_services(
        &self, peripheral_handle: PeripheralHandle, of_interest_hint: Option<Vec<Uuid>>,
    ) -> Result<()> {
        let device = self.device(peripheral_handle)?;
        let server = device.server()?;
        let services = device
            .gatt_operation(|| {
                Ok(match of_interest_hint.as_deref() {
                    Some([uuid]) => server.get_primary_services_with_str(&uuid.to_string()),
                    _ => server.get_primary_services(),
                })
            })
            .await?;
        for service in empty_if_not_found(services.map(|s| s.iter().collect()))? {
            let uuid = parse_uuid(&service.uuid());
            let service_handle = index(&mut device.connection().services, service, || {
                ServiceHandle(self.new_attribute_handle())
            });
            self.send(BackendEvent::GattService {
                peripheral_handle,
                service_handle,
                uuid,
            });
        }
        self.send(BackendEvent::GattServicesComplete {
            peripheral_handle,
            error: None,
        });
        Ok(())
    }

    async fn gatt_service_discover_includes(
        &self, peripheral_handle: PeripheralHandle, service_handle: ServiceHandle,
    ) -> Result<()> {
        // Browsers don't support included services discovery
        self.send(BackendEvent::GattIncludedServicesComplete {
            peripheral_handle,
            service_handle,
            error: None,
        });
        Ok(())
    }

    async fn gatt_service_discover_characteristics(
        &self, peripheral_handle: PeripheralHandle, service_handle: ServiceHandle,
    ) -> Result<()> {
        let device = self.device(peripheral_handle)?;
        let service = device.service(service_handle)?;
        let characteristics = device
            .gatt_operation(|| Ok(service.get_characteristics()))
            .await?;
        for characteristic in empty_if_not_found(characteristics.map(|c| c.iter().collect()))? {
            let uuid = parse_uuid(&characteristic.uuid());
            let properties = characteristic_properties(&characteristic);
            let characteristic_handle = index(
                &mut device.connection().characteristics,
                characteristic,
                || CharacteristicHandle(self.new_attribute_handle()),
            );
            self.send(BackendEvent::GattCharacteristic {
                peripheral_handle,
                service_handle,
                characteristic_handle,
                uuid,
                properties,
            });
        }
        self.send(BackendEvent::GattCharacteristicsComplete {
            peripheral_handle,
            service_handle,
            error: None,
        });
        Ok(())
    }

    async fn gatt_characteristic_read(
        &self, peripheral_handle: PeripheralHandle, _service_handle: ServiceHandle,
        characteristic_handle: CharacteristicHandle, _cache_mode: crate::CacheMode,
    ) -> Result<Vec<u8>> {
        let device = self.device(peripheral_handle)?;
        let characteristic = device.characteristic(characteristic_handle)?;
        device
            .gatt_operation(|| Ok(characteristic.read_value()))
            .await?
            .map(read_bytes)
            .map_err(|err| map_gatt_error(err, GattError::ReadNotPermitted))
    }

    async fn gatt_characteristic_write(
        &self, peripheral_handle: PeripheralHandle, _service_handle: ServiceHandle,
        characteristic_handle: CharacteristicHandle, write_type: WriteType, data: &[u8],
    ) -> Result<()> {
        let device = self.device(peripheral_handle)?;
        let characteristic = device.characteristic(characteristic_handle)?;
        let mut data = data.to_vec();
        device
            .gatt_operation(|| match write_type {
                WriteType::WithResponse => {
                    characteristic.write_value_with_response_with_u8_slice(&mut data)
                }
                WriteType::WithoutResponse => {
                    characteristic.write_value_without_response_with_u8_slice(&mut data)
                }
            })
            .await?
            .map(drop)
            .map_err(|err| map_gatt_error(err, GattError::WriteNotPermitted))
    }

    async fn gatt_characteristic_subscribe(
        &self, peripheral_handle: PeripheralHandle, service_handle: ServiceHandle,
        characteristic_handle: CharacteristicHandle,
    ) -> Result<()> {
        let device = self.device(peripheral_handle)?;
        let characteristic = device.characteristic(characteristic_handle)?;

        // Listen before starting so that we don't miss any values. There can only be one
        // listener, otherwise each value would be reported more than once.
        let is_new = {
            let mut connection = device.connection();
            let is_new = !connection
                .subscriptions
                .contains_key(&characteristic_handle);
            if is_new {
                let backend_bus = self.inner.backend_bus.clone();
                let source = characteristic.clone();
                let listener = EventListener::new(
                    &characteristic,
                    "characteristicvaluechanged",
                    move |_event| {
                        if let Some(value) = source.value() {
                            let _ = backend_bus.send(BackendEvent::GattCharacteristicNotify {
                                peripheral_handle,
                                service_handle,
                                characteristic_handle,
                                value: read_bytes(value),
                            });
                        }
                    },
                )?;
                connection
                    .subscriptions
                    .insert(characteristic_handle, listener);
            }
            is_new
        };

        let result = device
            .gatt_operation(|| Ok(characteristic.start_notifications()))
            .await
            .and_then(|result| {
                result
                    .map(drop)
                    .map_err(|err| map_gatt_error(err, GattError::Unsupported))
            });
        if result.is_err() && is_new {
            device
                .connection()
                .subscriptions
                .remove(&characteristic_handle);
        }
        result
    }

    async fn gatt_characteristic_unsubscribe(
        &self, peripheral_handle: PeripheralHandle, _service_handle: ServiceHandle,
        characteristic_handle: CharacteristicHandle,
    ) -> Result<()> {
        let device = self.device(peripheral_handle)?;
        let characteristic = device.characteristic(characteristic_handle)?;
        device
            .gatt_operation(|| Ok(characteristic.stop_notifications()))
            .await?
            .map_err(|err| map_gatt_error(err, GattError::Unsupported))?;
        device
            .connection()
            .subscriptions
            .remove(&characteristic_handle);
        Ok(())
    }

    async fn gatt_characteristic_discover_descriptors(
        &self, peripheral_handle: PeripheralHandle, service_handle: ServiceHandle,
        characteristic_handle: CharacteristicHandle,
    ) -> Result<()> {
        let device = self.device(peripheral_handle)?;
        let characteristic = device.characteristic(characteristic_handle)?;
        let descriptors = device
            .gatt_operation(|| Ok(characteristic.get_descriptors()))
            .await?;
        for descriptor in empty_if_not_found(descriptors.map(|d| d.iter().collect()))? {
            let uuid = parse_uuid(&descriptor.uuid());
            let descriptor_handle = index(&mut device.connection().descriptors, descriptor, || {
                DescriptorHandle(self.new_attribute_handle())
            });
            self.send(BackendEvent::GattDescriptor {
                peripheral_handle,
                service_handle,
                characteristic_handle,
                descriptor_handle,
                uuid,
            });
        }
        self.send(BackendEvent::GattDescriptorsComplete {
            peripheral_handle,
            service_handle,
            characteristic_handle,
            error: None,
        });
        Ok(())
    }

    async fn gatt_descriptor_read(
        &self, peripheral_handle: PeripheralHandle, _service_handle: ServiceHandle,
        _characteristic_handle: CharacteristicHandle, descriptor_handle: DescriptorHandle,
        _cache_mode: crate::CacheMode,
    ) -> Result<Vec<u8>> {
        let device = self.device(peripheral_handle)?;
        let descriptor = device.descriptor(descriptor_handle)?;
        device
            .gatt_operation(|| Ok(descriptor.read_value()))
            .await?
            .map(read_bytes)
            .map_err(|err| map_gatt_error(err, GattError::ReadNotPermitted))
    }

    async fn gatt_descriptor_write(
        &self, peripheral_handle: PeripheralHandle, _service_handle: ServiceHandle,
        _characteristic_handle: CharacteristicHandle, descriptor_handle: DescriptorHandle,
        data: &[u8],
    ) -> Result<()> {
        let device = self.device(peripheral_handle)?;
        let descriptor = device.descriptor(descriptor_handle)?;
        let mut data = data.to_vec();
        device
            .gatt_operation(|| descriptor.write_value_with_u8_slice(&mut data))
            .await?
            .map(drop)
            .map_err(|err| map_gatt_error(err, GattError::WriteNotPermitted))
    }

    fn flush(&self, id: u32) -> Result<()> {
        self.send(BackendEvent::Flush(id));
        Ok(())
    }
}
