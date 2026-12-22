//! Tests Bluey against the app in `ios-test-peripheral`, which needs to be running
//! on a nearby device. Pass `--two` to test with two devices at once, or `--name NAME` if
//! the device isn't listed as "BlueyTest".

#![cfg(not(target_os = "android"))]

#[cfg(not(target_arch = "wasm32"))]
mod checks;

#[cfg(not(target_arch = "wasm32"))]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    pretty_env_logger::formatted_builder()
        .filter_level(log::LevelFilter::Error)
        .parse_default_env()
        .init();

    let args: Vec<String> = std::env::args().collect();
    let two = args.iter().any(|arg| arg == "--two");
    let name = match args.iter().position(|arg| arg == "--name") {
        Some(i) => args.get(i + 1).ok_or("--name needs a value")?,
        None => "BlueyTest",
    };
    let session = bluey::session::SessionConfig::new().start().await?;
    let report = checks::run(&session, name, two, |line| println!("{line}")).await?;
    println!("{} passed, {} failed", report.passed, report.failed);
    if report.failed > 0 {
        return Err("Some checks failed".into());
    }
    Ok(())
}

#[cfg(target_arch = "wasm32")]
fn main() {
    println!("Example not currently supported for wasm");
}
