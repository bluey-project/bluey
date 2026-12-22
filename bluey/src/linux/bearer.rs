//! Connects to dual-mode devices over LE.
//!
//! `Device1.Connect` lets BlueZ choose between LE and classic Bluetooth (BR/EDR), and it can
//! connect audio profiles too. `Device1.Disconnect` drops both. BlueZ has separate interfaces for
//! each bearer, which `bluer` doesn't support.

use std::sync::Arc;
use std::time::Duration;

use dbus::arg::{prop_cast, PropMap};
use dbus::channel::Token;
use dbus::message::MatchRule;
use dbus::nonblock::stdintf::org_freedesktop_dbus::Properties;
use dbus::nonblock::{Proxy, SyncConnection};
use futures::channel::mpsc::UnboundedReceiver;
use futures::StreamExt;
use log::warn;

const SERVICE: &str = "org.bluez";
const DEVICE: &str = "org.bluez.Device1";
const LE: &str = "org.bluez.Bearer.LE1";
const CLASSIC: &str = "org.bluez.Bearer.BREDR1";
const TIMEOUT: Duration = Duration::from_secs(120);

/// A connection to the system bus, for the interfaces that `bluer` doesn't support
#[derive(Clone)]
pub(super) struct Bus(Arc<SyncConnection>);

impl std::fmt::Debug for Bus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Bus")
    }
}

impl Bus {
    pub(super) fn open() -> bluer::Result<Self> {
        let (resource, bus) = dbus_tokio::connection::new_system_sync()?;
        tokio::spawn(async move {
            let err = resource.await;
            warn!("Lost connection to D-Bus: {err}");
        });
        Ok(Self(bus))
    }
}

/// The connections to a device, which might support LE, classic Bluetooth or both
#[derive(Clone, Debug)]
pub(super) struct Bearers {
    bus: Bus,
    path: String,
}

impl Bearers {
    pub(super) fn new(bus: Bus, adapter: &str, address: bluer::Address) -> Self {
        let address = address.to_string().replace(':', "_");
        Self {
            bus,
            path: format!("/org/bluez/{adapter}/dev_{address}"),
        }
    }

    fn proxy(&self) -> Proxy<'_, &SyncConnection> {
        Proxy::new(SERVICE, &*self.path, TIMEOUT, &*self.bus.0)
    }

    async fn call(&self, interface: &str, method: &str) -> bluer::Result<()> {
        let () = self.proxy().method_call(interface, method, ()).await?;
        Ok(())
    }

    async fn is_bearer_connected(&self, bearer: &str) -> Option<bool> {
        self.proxy().get(bearer, "Connected").await.ok()
    }

    /// Whether the device has separate LE and classic connections. This is false for versions of
    /// BlueZ that don't have separate interfaces for them.
    async fn is_dual_mode(&self) -> bool {
        self.is_bearer_connected(CLASSIC).await.is_some()
            && self.is_bearer_connected(LE).await.is_some()
    }

    pub(super) async fn connect(&self) -> bluer::Result<()> {
        let interface = if self.is_dual_mode().await {
            LE
        } else {
            DEVICE
        };
        self.call(interface, "Connect").await
    }

    /// Disconnects, leaving any classic connection alone. BlueZ might return an error if there
    /// wasn't a connection.
    pub(super) async fn disconnect(&self) -> bluer::Result<()> {
        // This also cancels connection attempts, which the LE interface can't do
        let interface = match self.is_bearer_connected(CLASSIC).await {
            Some(true) => LE,
            _ => DEVICE,
        };
        self.call(interface, "Disconnect").await
    }

    pub(super) async fn is_connected(&self) -> bool {
        match self.is_bearer_connected(LE).await {
            Some(connected) => connected,
            None => self.is_bearer_connected(DEVICE).await.unwrap_or(false),
        }
    }

    /// Starts listening for the LE connection to drop, which `Device1` doesn't report if there's
    /// still a classic connection
    pub(super) async fn watch(&self) -> bluer::Result<LeEvents> {
        let rule = MatchRule::new_signal("org.freedesktop.DBus.Properties", "PropertiesChanged")
            .with_sender(SERVICE)
            .with_path(self.path.clone());
        let (matched, changes) = self.bus.0.add_match(rule).await?.stream();
        Ok(LeEvents {
            bus: self.bus.clone(),
            token: matched.token(),
            changes,
        })
    }
}

type Change = (String, PropMap, Vec<String>);

pub(super) struct LeEvents {
    bus: Bus,
    token: Token,
    changes: UnboundedReceiver<(dbus::Message, Change)>,
}

impl LeEvents {
    pub(super) async fn disconnected(&mut self) {
        while let Some((_, (interface, changed, _))) = self.changes.next().await {
            if interface == LE && prop_cast::<bool>(&changed, "Connected") == Some(&false) {
                return;
            }
        }
        // Without D-Bus, this can't tell. The device's own events end too.
        std::future::pending().await
    }
}

impl Drop for LeEvents {
    fn drop(&mut self) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (bus, token) = (self.bus.clone(), self.token);
        runtime.spawn(async move {
            let _ = bus.0.remove_match(token).await;
        });
    }
}
