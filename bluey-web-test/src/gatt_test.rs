//! Entry points for `run-gatt-test.mjs`
use std::time::Duration;

use bluey::session::{Filter, SessionConfig};
use bluey::uuid::uuid_from_u16;
use bluey::Event;
use futures::StreamExt;
use wasm_bindgen::prelude::*;

use crate::gatt_checks;
use crate::time::timeout;

fn report(line: &str) {
    web_sys::console::log_1(&format!("CHECK {line}").into());
}

/// Runs the same checks as Bluey's `gatt-test` example.
#[wasm_bindgen]
pub async fn run_gatt_checks() -> Result<u32, String> {
    // Shown by run-gatt-test.mjs if VERBOSE is set
    log::set_max_level(log::LevelFilter::Debug);
    let session = SessionConfig::new()
        .start()
        .await
        .map_err(|err| format!("{err:?}"))?;
    let results = gatt_checks::run(&session, "BlueyTest", false, report)
        .await
        .map_err(|err| err.to_string())?;
    report(&format!(
        "{} passed, {} failed",
        results.passed, results.failed
    ));
    Ok(results.failed)
}

/// Checks that losing the connection is reported, which needs a peripheral that
/// disconnects shortly after connecting.
#[wasm_bindgen]
pub async fn run_disconnect_check() -> Result<u32, String> {
    let check = async {
        let session = SessionConfig::new().start().await?;
        let mut events = Box::pin(session.events()?);
        let mut filter = Filter::new();
        filter.add_service(uuid_from_u16(0x180D));
        session.select_peripheral(filter).await?;
        let mut selected = None;
        while let Some(event) = events.next().await {
            match event {
                Event::PeripheralSelected { peripheral, .. } => {
                    peripheral.connect().await?;
                    // Dropping this would disconnect
                    selected = Some(peripheral);
                }
                Event::PeripheralDisconnected { peripheral, .. } => {
                    return Ok(selected == Some(peripheral));
                }
                _ => {}
            }
        }
        bluey::Result::Ok(false)
    };
    let result = timeout(Duration::from_secs(5), check).await;
    let ok = matches!(result, Ok(Ok(true)));
    let status = if ok { "PASS" } else { "FAIL" };
    report(&format!("{status} disconnected by peripheral: {result:?}"));
    Ok(!ok as u32)
}
