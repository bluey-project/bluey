//! GATT checks against a peripheral with known services
//!
//! These are shared with Bluey-UI's `android-test` feature, to run them on Android,
//! and with `bluey-web-test`, which provides a `time` module for browsers.

use bluey::{
    characteristic::{Characteristic, WriteType},
    l2cap::{L2capChannel, L2capSecurity},
    peripheral::Peripheral,
    service::Service,
    session::{Filter, Session},
    uuid::uuid_from_u16,
    CacheMode, Event,
};
use futures::io::{AsyncReadExt, AsyncWriteExt};
use futures::{Stream, StreamExt};
use std::fmt::Debug;
use std::future::Future;
use std::time::Duration;
#[cfg(not(target_arch = "wasm32"))]
use tokio::time::{sleep, timeout, Instant};
use uuid::Uuid;

#[cfg(target_arch = "wasm32")]
use super::time::{sleep, timeout, Instant};

/// Whether the platform can read the RSSI of a connected peripheral
const HAS_RSSI: bool = !cfg!(any(
    target_arch = "wasm32",
    target_os = "linux",
    target_os = "windows"
));
/// Browsers don't support these
const HAS_INCLUDED_SERVICES: bool = !cfg!(target_arch = "wasm32");

const HEART_RATE_SERVICE: Uuid = uuid_from_u16(0x180D);
const EXTENDED_PROPERTIES: Uuid = uuid_from_u16(0x2900);
const USER_DESCRIPTION: Uuid = uuid_from_u16(0x2901);
const CLIENT_CONFIGURATION: Uuid = uuid_from_u16(0x2902);

// These match ios-test-peripheral/BlueyPeripheral/App.swift and
// android-test-app/fixtures/gatt_test.py
const TEST_SERVICE: Uuid = test_uuid(0x0001);
const READ: Uuid = test_uuid(0x0002);
const ECHO: Uuid = test_uuid(0x0003);
const WRITE_WITHOUT_RESPONSE: Uuid = test_uuid(0x0004);
const NOTIFY: Uuid = test_uuid(0x0005);
const INDICATE: Uuid = test_uuid(0x0006);
const REFUSED: Uuid = test_uuid(0x0007);
const INCLUDED_SERVICE: Uuid = test_uuid(0x0010);
// Bumble only supports including services with 16-bit UUIDs
const BUMBLE_INCLUDED_SERVICE: Uuid = uuid_from_u16(0xFFF0);
const INCLUDED_READ: Uuid = test_uuid(0x0011);
const L2CAP_SERVICE: Uuid = test_uuid(0x0020);
const L2CAP_PSM: Uuid = test_uuid(0x0021);
const L2CAP_RECEIVED: Uuid = test_uuid(0x0022);

const fn test_uuid(n: u128) -> Uuid {
    Uuid::from_u128(0xB1E70000_5A3F_4DF6_B802_3D3011084818 | (n << 96))
}

pub struct Report {
    log: fn(&str),
    pub passed: u32,
    pub failed: u32,
}

impl Report {
    fn check(&mut self, name: &str, ok: bool, detail: impl Debug) {
        if ok {
            self.passed += 1;
        } else {
            self.failed += 1;
        }
        let result = if ok { "PASS" } else { "FAIL" };
        (self.log)(&format!("{result} {name}: {detail:?}"));
    }

    fn check_ok<T: Debug>(&mut self, name: &str, result: Result<T, String>) {
        self.check(name, result.is_ok(), result);
    }

    fn check_both<A: Debug, B: Debug>(
        &mut self, name: &str, results: (Result<A, String>, Result<B, String>),
    ) {
        self.check(name, results.0.is_ok() && results.1.is_ok(), results);
    }
}

const TIMED_OUT: &str = "TIMED OUT";

/// Bounds a request so that one that never completes is reported as a failure.
async fn limit<T>(request: impl Future<Output = bluey::Result<T>>) -> Result<T, String> {
    match timeout(Duration::from_secs(8), request).await {
        Ok(result) => result.map_err(|err| format!("{err:?}")),
        Err(_) => Err(TIMED_OUT.to_string()),
    }
}

/// Browsers might not say why an operation failed
fn is_refused<T>(result: &Result<T, String>, reason: &str) -> bool {
    let is_web = cfg!(target_arch = "wasm32");
    matches!(result, Err(err) if err.contains(reason)
        || is_web && err.contains("PeripheralGattProtocolError"))
}

async fn wait_for(
    events: &mut (impl Stream<Item = Event> + Unpin), matches: impl Fn(&Event) -> bool,
) -> bool {
    timeout(Duration::from_secs(5), async {
        while let Some(event) = events.next().await {
            if matches(&event) {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false)
}

/// Discards events that have already been queued.
async fn drain(events: &mut (impl Stream<Item = Event> + Unpin)) {
    while timeout(Duration::from_millis(1), events.next())
        .await
        .is_ok()
    {}
}

fn read_counter(value: &[u8]) -> u32 {
    u32::from_le_bytes(value.try_into().expect("a 4 byte counter"))
}

fn counts_from_zero(values: &[u32]) -> bool {
    values.iter().enumerate().all(|(i, v)| *v == i as u32)
}

fn find(characteristics: &[Characteristic], uuid: Uuid) -> Characteristic {
    characteristics
        .iter()
        .find(|c| c.uuid().ok() == Some(uuid))
        .unwrap_or_else(|| panic!("Missing characteristic {uuid}"))
        .clone()
}

async fn find_peripherals(
    session: &Session, expected_name: &str, count: usize,
) -> bluey::Result<Vec<Peripheral>> {
    let mut events = Box::pin(session.events()?);
    let mut filter = Filter::new();
    filter.add_service(HEART_RATE_SERVICE);
    if !session.supports_scanning() {
        filter.add_optional_service(TEST_SERVICE);
        session.select_peripheral(filter).await?;
        while let Some(event) = events.next().await {
            match event {
                Event::PeripheralSelected { peripheral, .. } => return Ok(vec![peripheral]),
                Event::PeripheralSelectionCancelled | Event::PeripheralSelectionFailed { .. } => {
                    break
                }
                _ => {}
            }
        }
        return Ok(vec![]);
    }
    session.start_scanning(filter).await?;

    let mut found = vec![];
    let _ = timeout(Duration::from_secs(15), async {
        while found.len() < count {
            match events.next().await {
                Some(Event::PeripheralFound {
                    peripheral, name, ..
                }) if name == expected_name => found.push(peripheral),
                Some(_) => {}
                None => break,
            }
        }
    })
    .await;
    session.stop_scanning().await?;
    Ok(found)
}

async fn test_values(
    report: &mut Report, events: &mut (impl Stream<Item = Event> + Unpin),
    characteristics: &[Characteristic],
) {
    let read = find(characteristics, READ);
    let echo = find(characteristics, ECHO);
    let refused = find(characteristics, REFUSED);

    let r = limit(read.read_value(CacheMode::Uncached)).await;
    report.check("read", r.as_deref() == Ok(b"bluey-read"), r);

    for len in [1, 20, 180, 400, 512] {
        let data: Vec<u8> = (0..len).map(|i| (i * 7) as u8).collect();
        let w = limit(echo.write_value(WriteType::WithResponse, &data)).await;
        let r = limit(echo.read_value(CacheMode::Uncached)).await;
        report.check(
            &format!("write and read back {len} bytes"),
            w.is_ok() && r.as_ref() == Ok(&data),
            (w, r.map(|v| v.len())),
        );
    }

    let write = find(characteristics, WRITE_WITHOUT_RESPONSE);
    let w = limit(write.write_value(WriteType::WithoutResponse, b"no-response")).await;
    sleep(Duration::from_millis(300)).await;
    let r = limit(echo.read_value(CacheMode::Uncached)).await;
    report.check(
        "write without response",
        w.is_ok() && r.as_deref() == Ok(b"no-response"),
        (w, r),
    );

    drain(events).await;
    let r = limit(refused.read_value(CacheMode::Uncached)).await;
    report.check("refused read", is_refused(&r, "ReadNotPermitted"), r);
    let notified = timeout(Duration::from_millis(500), async {
        while let Some(event) = events.next().await {
            if matches!(event, Event::ServiceGattCharacteristicValueNotify { .. }) {
                break;
            }
        }
    })
    .await
    .is_ok();
    report.check("refused read doesn't report a value", !notified, ());
    let r = limit(refused.write_value(WriteType::WithResponse, b"x")).await;
    report.check("refused write", is_refused(&r, "WriteNotPermitted"), r);
}

async fn test_notifications(
    report: &mut Report, events: &mut (impl Stream<Item = Event> + Unpin),
    characteristics: &[Characteristic],
) {
    let read = find(characteristics, READ);
    for (name, uuid, min_values) in [
        ("notify", NOTIFY, 20),
        ("indicate", INDICATE, 4),
        ("notify again", NOTIFY, 20),
    ] {
        let characteristic = find(characteristics, uuid);
        report.check_ok(
            &format!("{name}: subscribe"),
            limit(characteristic.subscribe()).await,
        );

        let mut values = vec![];
        let end = Instant::now() + Duration::from_secs(5);
        while let Ok(Some(event)) =
            timeout(end.saturating_duration_since(Instant::now()), events.next()).await
        {
            match event {
                Event::ServiceGattCharacteristicValueNotify {
                    characteristic: source,
                    value,
                    ..
                } if source == characteristic => values.push(read_counter(&value)),
                _ => {}
            }
        }
        report.check(
            &format!("{name}: values in order without gaps"),
            values.len() >= min_values && counts_from_zero(&values),
            &values,
        );

        report.check_ok(
            &format!("{name}: read another characteristic while subscribed"),
            limit(read.read_value(CacheMode::Uncached)).await,
        );
        report.check_ok(
            &format!("{name}: unsubscribe"),
            limit(characteristic.unsubscribe()).await,
        );
        sleep(Duration::from_millis(500)).await;
        drain(events).await;
        let notified = timeout(Duration::from_secs(2), async {
            while let Some(event) = events.next().await {
                if matches!(event, Event::ServiceGattCharacteristicValueNotify { .. }) {
                    break;
                }
            }
        })
        .await
        .is_ok();
        report.check(&format!("{name}: stops after unsubscribing"), !notified, ());
    }
}

async fn check_descriptor(
    report: &mut Report, name: &str, characteristic: &Characteristic, uuid: Uuid, expected: &[u8],
) {
    let descriptors = characteristic.descriptors().unwrap_or_default();
    match descriptors.iter().find(|d| d.uuid().ok() == Some(uuid)) {
        Some(descriptor) => {
            let r = limit(descriptor.read_value(CacheMode::Uncached)).await;
            // iOS ends strings with a zero, which CoreBluetooth hides
            let matches = r.as_deref().is_ok_and(|value| {
                value == expected
                    || uuid == USER_DESCRIPTION && value.strip_suffix(&[0]) == Some(expected)
            });
            report.check(name, matches, r);
        }
        None => report.check(name, false, "descriptor not found"),
    }
}

async fn test_descriptors(report: &mut Report, characteristics: &[Characteristic]) {
    let echo = find(characteristics, ECHO);
    let notify = find(characteristics, NOTIFY);
    let indicate = find(characteristics, INDICATE);

    report.check_ok("subscribe", limit(notify.subscribe()).await);
    for characteristic in [&echo, &notify, &indicate] {
        report.check_ok(
            "discover descriptors",
            limit(characteristic.discover_descriptors()).await,
        );
    }
    sleep(Duration::from_millis(300)).await;

    check_descriptor(
        report,
        "string descriptor",
        &echo,
        USER_DESCRIPTION,
        b"Echo value",
    )
    .await;
    check_descriptor(
        report,
        "number descriptor",
        &echo,
        EXTENDED_PROPERTIES,
        &[1, 0],
    )
    .await;
    // Only one of these is subscribed, so confusing them gives the wrong value
    let name = "same descriptor UUID, subscribed";
    check_descriptor(report, name, &notify, CLIENT_CONFIGURATION, &[1, 0]).await;
    let name = "same descriptor UUID, not subscribed";
    check_descriptor(report, name, &indicate, CLIENT_CONFIGURATION, &[0, 0]).await;

    report.check_ok("unsubscribe", limit(notify.unsubscribe()).await);
}

async fn test_overlapping_requests(
    report: &mut Report, peripheral: &Peripheral, service: &Service,
    characteristics: &[Characteristic],
) {
    let read = find(characteristics, READ);
    let echo = find(characteristics, ECHO);
    let indicate = find(characteristics, INDICATE);
    let refused = find(characteristics, REFUSED);

    macro_rules! check_overlapping {
        ($name:literal, $a:expr, $b:expr) => {
            report.check_both(
                concat!("overlapping ", $name),
                tokio::join!(limit($a), limit($b)),
            )
        };
    }
    check_overlapping!(
        "reads of different characteristics",
        read.read_value(CacheMode::Uncached),
        echo.read_value(CacheMode::Uncached)
    );
    check_overlapping!(
        "reads of one characteristic",
        read.read_value(CacheMode::Uncached),
        read.read_value(CacheMode::Uncached)
    );
    check_overlapping!(
        "writes",
        echo.write_value(WriteType::WithResponse, b"one"),
        echo.write_value(WriteType::WithResponse, b"two")
    );
    if HAS_RSSI {
        check_overlapping!("RSSI reads", peripheral.read_rssi(), peripheral.read_rssi());
    }
    if HAS_INCLUDED_SERVICES {
        check_overlapping!(
            "included service discovery",
            service.discover_included_services(),
            service.discover_included_services()
        );
    }
    check_overlapping!(
        "service discovery",
        peripheral.discover_services(None),
        peripheral.discover_services(None)
    );
    check_overlapping!(
        "characteristic discovery",
        service.discover_characteristics(),
        service.discover_characteristics()
    );
    sleep(Duration::from_millis(300)).await;
    let services = peripheral.primary_services();
    let count = services
        .iter()
        .filter(|s| s.uuid().ok() == Some(TEST_SERVICE))
        .count();
    report.check("services aren't duplicated", count == 1, count);
    let count = service.characteristics().map(|c| c.len()).unwrap_or(0);
    report.check("characteristics aren't duplicated", count == 6, count);
    check_overlapping!(
        "descriptor discovery",
        echo.discover_descriptors(),
        echo.discover_descriptors()
    );
    check_overlapping!("subscribes", indicate.subscribe(), indicate.subscribe());
    check_overlapping!(
        "unsubscribes",
        indicate.unsubscribe(),
        indicate.unsubscribe()
    );

    let (a, b) = tokio::join!(
        limit(refused.write_value(WriteType::WithResponse, b"x")),
        limit(echo.write_value(WriteType::WithResponse, b"y"))
    );
    report.check(
        "overlapping refused and accepted writes",
        a.is_err() && b.is_ok(),
        (a, b),
    );
}

async fn test_included_services(
    report: &mut Report, events: &mut (impl Stream<Item = Event> + Unpin), service: &Service,
) {
    report.check_ok(
        "discover included services",
        limit(service.discover_included_services()).await,
    );
    wait_for(events, |e| {
        matches!(e, Event::ServiceIncludedGattServicesComplete { .. })
    })
    .await;
    let included_services = service.included_services().unwrap_or_default();
    let included: Vec<_> = included_services
        .iter()
        .filter_map(|s| s.uuid().ok())
        .collect();
    report.check(
        "included service",
        included == [INCLUDED_SERVICE] || included == [BUMBLE_INCLUDED_SERVICE],
        &included,
    );
    if let Some(included_service) = included_services.first() {
        test_included_service(report, events, included_service).await;
    }
}

async fn test_included_service(
    report: &mut Report, events: &mut (impl Stream<Item = Event> + Unpin), service: &Service,
) {
    report.check_ok(
        "discover included service's characteristics",
        limit(service.discover_characteristics()).await,
    );
    wait_for(events, |e| {
        matches!(e, Event::ServiceGattCharacteristicsComplete { .. })
    })
    .await;
    let characteristics = service.characteristics().unwrap_or_default();
    let uuids: Vec<_> = characteristics
        .iter()
        .filter_map(|c| c.uuid().ok())
        .collect();
    report.check(
        "included service's characteristics",
        uuids == [INCLUDED_READ],
        &uuids,
    );
    if let Some(characteristic) = characteristics.first() {
        let r = limit(characteristic.read_value(CacheMode::Uncached)).await;
        report.check(
            "read included service's characteristic",
            r.as_deref() == Ok(b"included"),
            r,
        );
    }
}

/// Bounds I/O on an L2CAP channel, which can take a while
async fn limit_io<T>(io: impl Future<Output = std::io::Result<T>>) -> Result<T, String> {
    match timeout(Duration::from_secs(60), io).await {
        Ok(result) => result.map_err(|err| format!("{err:?}")),
        Err(_) => Err(TIMED_OUT.to_string()),
    }
}

/// The repeating pattern sent by the source channel, which isn't aligned with any packet size
fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

async fn check_echo(report: &mut Report, name: &str, channel: L2capChannel, len: usize) {
    let data = pattern(len);
    let mut echoed = vec![0; len];
    let start = Instant::now();
    let (mut reader, mut writer) = channel.split();
    let (w, r) = tokio::join!(
        limit_io(async {
            writer.write_all(b"e").await?;
            writer.write_all(&data).await?;
            writer.flush().await
        }),
        limit_io(reader.read_exact(&mut echoed))
    );
    let elapsed = start.elapsed();
    let ok = w.is_ok() && r.is_ok() && echoed == data;
    report.check(name, ok, (w, r, elapsed));
    report.check_ok(&format!("{name}: close"), limit_io(writer.close()).await);
}

/// Returns the PSM that was tested
async fn test_l2cap(
    report: &mut Report, session: &Session, peripheral: &Peripheral,
) -> Option<u16> {
    let open = |psm| limit(peripheral.open_l2cap_channel(psm, L2capSecurity::None));
    if !session.supports_l2cap() {
        let r = open(0x80).await.map(drop);
        report.check(
            "L2CAP is unsupported",
            r == Err("Unsupported".to_string()),
            r,
        );
        return None;
    }
    let Some(service) = peripheral.service(L2CAP_SERVICE) else {
        report.check("has L2CAP service", false, ());
        return None;
    };
    report.check_ok(
        "discover L2CAP service",
        limit(service.discover_characteristics()).await,
    );
    sleep(Duration::from_millis(300)).await;
    let characteristics = service.characteristics().unwrap_or_default();
    let r = limit(find(&characteristics, L2CAP_PSM).read_value(CacheMode::Uncached)).await;
    let psm = match r.as_deref() {
        Ok(&[a, b]) => u16::from_le_bytes([a, b]),
        _ => 0,
    };
    report.check("L2CAP PSM", psm != 0, r);
    if psm == 0 {
        return None;
    }

    for len in [1, 5000, 300_000] {
        let name = format!("L2CAP echo {len} bytes");
        match open(psm).await {
            Ok(channel) => check_echo(report, &name, channel, len).await,
            Err(err) => report.check(&name, false, err),
        }
    }

    // Closing straight after writing shouldn't lose anything
    match open(psm).await {
        Ok(mut channel) => {
            let data = vec![b'r'; 20_000];
            let w = limit_io(channel.write_all(&data)).await;
            let c = limit_io(channel.close()).await;
            sleep(Duration::from_secs(1)).await;
            let received = find(&characteristics, L2CAP_RECEIVED);
            let received = limit(received.read_value(CacheMode::Uncached)).await;
            let received = received.map(|value| read_counter(&value));
            report.check(
                "L2CAP close sends everything",
                w.is_ok() && c.is_ok() && received == Ok(20_000),
                (w, c, received),
            );
        }
        Err(err) => report.check("open L2CAP sink", false, err),
    }

    // The peripheral has to wait for us, and we shouldn't lose what it sent before closing
    match open(psm).await {
        Ok(mut channel) => {
            report.check_ok(
                "L2CAP request source",
                limit_io(channel.write_all(b"s")).await,
            );
            sleep(Duration::from_secs(2)).await;
            let mut received = vec![];
            let r = limit_io(channel.read_to_end(&mut received)).await;
            report.check(
                "L2CAP slow reader and close by peripheral",
                r.is_ok() && received == pattern(100_000),
                (r, received.len()),
            );
            let r = limit_io(channel.write_all(b"x")).await;
            let refused = matches!(&r, Err(err) if err != TIMED_OUT);
            report.check("L2CAP write after close", refused, r);
        }
        Err(err) => report.check("open L2CAP source", false, err),
    }

    // Nothing should be listening on the second PSM
    let (a, b) = tokio::join!(open(psm), open(0xFE));
    let ok = a.is_ok() && matches!(&b, Err(err) if err != TIMED_OUT);
    report.check(
        "overlapping accepted and refused L2CAP channels",
        ok,
        (a, b),
    );
    Some(psm)
}

/// Runs through everything from connecting to disconnecting. Returns early if
/// there's no point in continuing.
async fn test_connection(report: &mut Report, session: &Session, peripheral: &Peripheral) {
    let mut events = Box::pin(session.peripheral_events(peripheral).unwrap());

    let r = limit(peripheral.connect()).await;
    let connected = r.is_ok();
    report.check_ok("connect", r);
    if !connected {
        return;
    }
    let ok = wait_for(&mut events, |e| {
        matches!(e, Event::PeripheralConnected { .. })
    })
    .await;
    report.check("connected event", ok, ());
    if HAS_RSSI {
        let r = limit(peripheral.read_rssi()).await;
        report.check("read RSSI", matches!(r, Ok(-127..=20)), r);
    }

    report.check_ok(
        "discover services",
        limit(peripheral.discover_services(None)).await,
    );
    let ok = wait_for(&mut events, |e| {
        matches!(e, Event::PeripheralPrimaryGattServicesComplete { .. })
    })
    .await;
    report.check("services complete event", ok, ());
    let has_heart_rate = peripheral.service(HEART_RATE_SERVICE).is_some();
    report.check("has heart rate service", has_heart_rate, ());
    let Some(service) = peripheral.service(TEST_SERVICE) else {
        report.check("has test service", false, ());
        return;
    };

    if HAS_INCLUDED_SERVICES {
        test_included_services(report, &mut events, &service).await;
    }

    report.check_ok(
        "discover characteristics",
        limit(service.discover_characteristics()).await,
    );
    let ok = wait_for(&mut events, |e| {
        matches!(e, Event::ServiceGattCharacteristicsComplete { .. })
    })
    .await;
    report.check("characteristics complete event", ok, ());
    let characteristics = service.characteristics().unwrap_or_default();
    report.check(
        "characteristic count",
        characteristics.len() == 6,
        characteristics.len(),
    );
    if characteristics.len() != 6 {
        return;
    }

    test_values(report, &mut events, &characteristics).await;
    test_notifications(report, &mut events, &characteristics).await;
    test_descriptors(report, &characteristics).await;
    test_overlapping_requests(report, peripheral, &service, &characteristics).await;

    let echo_psm = test_l2cap(report, session, peripheral).await;
    let mut channel = None;
    if let Some(psm) = echo_psm {
        match limit(peripheral.open_l2cap_channel(psm, L2capSecurity::None)).await {
            Ok(opened) => channel = Some(opened),
            Err(err) => report.check("open L2CAP before disconnecting", false, err),
        }
    }

    // These are polled in order, so the others are in progress when disconnecting
    let read = find(&characteristics, READ);
    let echo = find(&characteristics, ECHO);
    let indicate = find(&characteristics, INDICATE);
    let (a, b, c, d, e, disconnected) = tokio::join!(
        limit(read.read_value(CacheMode::Uncached)),
        limit(echo.write_value(WriteType::WithResponse, b"z")),
        limit(indicate.subscribe()),
        limit(peripheral.discover_services(None)),
        limit(async {
            if HAS_RSSI {
                peripheral.read_rssi().await
            } else {
                Ok(0)
            }
        }),
        limit(peripheral.disconnect())
    );
    report.check_ok("disconnect", disconnected);
    let pending = [a.map(drop), b, c, d, e.map(drop)];
    let ok = pending.iter().all(|r| r != &Err(TIMED_OUT.to_string()));
    report.check("pending requests finish on disconnect", ok, &pending);
    let ok = wait_for(&mut events, |e| {
        matches!(e, Event::PeripheralDisconnected { .. })
    })
    .await;
    report.check("disconnected event", ok, ());
    if let Some(mut channel) = channel {
        let r = limit_io(channel.read(&mut [0; 8])).await;
        let ended = r == Ok(0) || matches!(&r, Err(err) if err != TIMED_OUT);
        report.check("disconnecting ends L2CAP channels", ended, r);
        let r = limit(peripheral.open_l2cap_channel(channel.psm(), L2capSecurity::None)).await;
        report.check("L2CAP needs a connection", r.is_err(), r);
    }
    let r = limit(read.read_value(CacheMode::Uncached)).await;
    report.check(
        "stale characteristic",
        matches!(&r, Err(err) if err.contains("InvalidStateReference")),
        r,
    );
}

/// Chrome reports a disconnect before the system has finished disconnecting. On macOS
/// that then ends a new connection, if there's already one.
///
/// BlueZ can forget a device that isn't paired, so it needs to be found again.
async fn before_reconnecting(report: &mut Report, session: &Session) {
    if cfg!(target_arch = "wasm32") {
        sleep(Duration::from_secs(1)).await;
    }
    if cfg!(target_os = "linux") {
        report.check_ok(
            "scan again",
            limit(session.start_scanning(Filter::new())).await,
        );
        sleep(Duration::from_secs(6)).await;
        report.check_ok("stop scanning", limit(session.stop_scanning()).await);
    }
}

async fn test_one(report: &mut Report, session: &Session, peripheral: &Peripheral) {
    // The second time checks that reconnecting works
    for round in 1..=2 {
        (report.log)(&format!("Connection {round}:"));
        test_connection(report, session, peripheral).await;
        before_reconnecting(report, session).await;
    }

    (report.log)("Connection attempts:");
    report.check_ok(
        "disconnect when not connected",
        limit(peripheral.disconnect()).await,
    );
    let results = tokio::join!(limit(peripheral.connect()), limit(peripheral.disconnect()));
    report.check(
        "cancel a connection attempt",
        results.0 != Err(TIMED_OUT.to_string()) && results.1.is_ok(),
        results,
    );
    before_reconnecting(report, session).await;
    report.check_both(
        "overlapping connects",
        tokio::join!(limit(peripheral.connect()), limit(peripheral.connect())),
    );
    report.check_ok("disconnect", limit(peripheral.disconnect()).await);
}

async fn test_two(report: &mut Report, session: &Session, a: &Peripheral, b: &Peripheral) {
    let mut events = Box::pin(session.events().unwrap());

    report.check_both(
        "connect to both",
        tokio::join!(limit(a.connect()), limit(b.connect())),
    );
    report.check_both(
        "discover services on both",
        tokio::join!(
            limit(a.discover_services(None)),
            limit(b.discover_services(None))
        ),
    );
    sleep(Duration::from_millis(300)).await;
    let (Some(service_a), Some(service_b)) = (a.service(TEST_SERVICE), b.service(TEST_SERVICE))
    else {
        report.check("both have the test service", false, ());
        return;
    };
    report.check_both(
        "discover characteristics on both",
        tokio::join!(
            limit(service_a.discover_characteristics()),
            limit(service_b.discover_characteristics())
        ),
    );
    sleep(Duration::from_millis(300)).await;
    let characteristics_a = service_a.characteristics().unwrap_or_default();
    let characteristics_b = service_b.characteristics().unwrap_or_default();
    if characteristics_a.len() != 6 || characteristics_b.len() != 6 {
        report.check("both have all characteristics", false, ());
        return;
    }

    let echo_a = find(&characteristics_a, ECHO);
    let echo_b = find(&characteristics_b, ECHO);
    report.check_both(
        "write to both",
        tokio::join!(
            limit(echo_a.write_value(WriteType::WithResponse, b"device A")),
            limit(echo_b.write_value(WriteType::WithResponse, b"device B"))
        ),
    );
    let (r_a, r_b) = tokio::join!(
        limit(echo_a.read_value(CacheMode::Uncached)),
        limit(echo_b.read_value(CacheMode::Uncached))
    );
    report.check(
        "each has its own value",
        r_a.as_deref() == Ok(b"device A") && r_b.as_deref() == Ok(b"device B"),
        (r_a, r_b),
    );

    let notify_a = find(&characteristics_a, NOTIFY);
    let notify_b = find(&characteristics_b, NOTIFY);
    drain(&mut events).await;
    report.check_both(
        "subscribe to both",
        tokio::join!(limit(notify_a.subscribe()), limit(notify_b.subscribe())),
    );
    let (mut values_a, mut values_b) = (vec![], vec![]);
    let mut values_b_at_disconnect = None;
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(9) {
        if values_b_at_disconnect.is_none() && start.elapsed() > Duration::from_secs(5) {
            report.check_ok("disconnect only A", limit(a.disconnect()).await);
            values_b_at_disconnect = Some(values_b.len());
        }
        if let Ok(Some(Event::ServiceGattCharacteristicValueNotify {
            peripheral,
            characteristic,
            value,
            ..
        })) = timeout(Duration::from_millis(250), events.next()).await
        {
            if &peripheral == a && characteristic == notify_a {
                values_a.push(read_counter(&value));
            } else if &peripheral == b && characteristic == notify_b {
                values_b.push(read_counter(&value));
            }
        }
    }
    for (name, values) in [("A", &values_a), ("B", &values_b)] {
        report.check(
            &format!("{name}: values in order without gaps"),
            values.len() >= 20 && counts_from_zero(values),
            values,
        );
    }
    // Some of these may have been queued before disconnecting, but not this many
    let after = values_b.len() - values_b_at_disconnect.unwrap_or(values_b.len());
    report.check("B keeps notifying after A disconnects", after >= 12, after);
    let r = limit(echo_b.read_value(CacheMode::Uncached)).await;
    report.check("B is still readable", r.as_deref() == Ok(b"device B"), r);
    report.check_ok("disconnect B", limit(b.disconnect()).await);
}

/// Runs the checks, passing each result to `log`.
///
/// The peripheral advertises as `BlueyTest`, but platforms might give the name of the
/// device that it's running on instead.
pub async fn run(
    session: &Session, name: &str, two: bool, log: fn(&str),
) -> Result<Report, Box<dyn std::error::Error>> {
    let needed = if two { 2 } else { 1 };
    let found = find_peripherals(session, name, needed).await?;
    if found.len() < needed {
        return Err(format!("Found {} of {needed} devices named {name}", found.len()).into());
    }

    let mut report = Report {
        log,
        passed: 0,
        failed: 0,
    };
    if two {
        test_two(&mut report, session, &found[0], &found[1]).await;
    } else {
        test_one(&mut report, session, &found[0]).await;
    }
    Ok(report)
}
