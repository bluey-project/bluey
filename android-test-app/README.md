# Bluey-UI Android emulator tests

Run the suite from the repository root.

```sh
export ANDROID_HOME="$HOME/Android/Sdk"
export ANDROID_TEST_AVD=test
cargo test -p android-test-app -- --ignored --nocapture
```

The tests use an existing AVD named `test` by default.
Use `"$ANDROID_HOME/emulator/emulator" -list-avds` to find another name.
Choose an image with Bluetooth LE enabled and no lock screen PIN. The tests
were verified on Linux with KVM, Android Emulator 36.4.10 and the Android
36.1 Google Play x86_64 image.

On Apple Silicon, use an arm64-v8a image and install the
`aarch64-linux-android` Rust target instead of the x86_64 one. All
the tests were verified on macOS with Android Emulator 37.3.10 and the Android
36 AOSP arm64-v8a image.

Install the [Bluey-UI Android build prerequisites](../bluey-ui/README.md#building-on-android),
SDK Platform Tools and the Android Emulator. The runner defaults to the NDK
under `$ANDROID_HOME/ndk/29.0.14206865` and respects `ANDROID_NDK_HOME`.
For the emulator, install the x86_64 Rust target and cargo-ndk.

```sh
rustup target add x86_64-linux-android
cargo install cargo-ndk
```

The Bumble tests also need [uv](https://docs.astral.sh/uv/) on PATH. On first
use, uv may download Python 3.12 and the dependencies pinned in the
[fixture](fixtures/heart_rate.py). The host and emulator must share a
[Netsim instance](https://google.github.io/bumble/platforms/android.html).
Run one suite at a time. Tests within one invocation run serially.

## Scenarios

Run a test individually with its name before the double dash.

```sh
cargo test -p android-test-app scan_and_stop -- --ignored --nocapture
cargo test -p android-test-app bumble_gatt -- --ignored --nocapture
cargo test -p android-test-app bumble_gatt_checks -- --ignored --nocapture
cargo test -p android-test-app bumble_companion -- --ignored --nocapture
cargo test -p android-test-app activity_restarts -- --ignored --nocapture
cargo test -p android-test-app bumble_scan_without_location -- --ignored --nocapture
cargo test -p android-test-app permissions_connect_denied -- --ignored --nocapture
cargo test -p android-test-app permissions_revoked -- --ignored --nocapture
```

- `scan_and_stop` checks the scan controls and Android BLE backend without uv.
- `bumble_gatt` starts scanning, then launches a virtual heart-rate monitor.
  It connects by address, browses services and characteristics by UUID and
  waits for two 72 bpm notifications. It unsubscribes and reads 87% battery
  to check that the GATT queue still processes requests. It then reads a
  characteristic of an included service. Closing the fixture's
  stdin requests a peer-initiated disconnect. The test checks that Bluey
  reports no error, restarts the peripheral at the same address, reconnects
  and reads the battery again.
- `bumble_gatt_checks` runs the checks from Bluey's `gatt-test` example inside
  the app, against a peripheral with the same services as
  [ios-test-peripheral](../ios-test-peripheral/README.md). These cover writes,
  refused requests, descriptors, indications, overlapping requests,
  L2CAP channels, disconnecting from the app and reconnecting.
- `activity_restarts` changes the system theme while the app is open, then has
  Android destroy the activity in the background and reopens it. It checks that
  scanning still works each time.
- `bumble_companion` accepts only the Android connection prompt. It declines
  the Android device picker, checks for a single cancellation, then reopens
  it and chooses `Bluey HRM`. The test connects, reads 87% battery and checks
  that Bluey never started a scan or showed a warning. It also verifies
  that scan and location permissions remain denied. This test needs an
  image with Companion Device Manager and UI Automator. The picker controls
  come from Android's UI hierarchy, so their resource IDs may differ on
  other system images.
- `bumble_scan_without_location` denies scan access on a fresh install,
  checks the rationale flag, retries and grants scan access. It verifies
  that the monitor appears without connect or location permissions. It also
  checks the Tx power, service data and address type found by the scan. The
  address type needs an image with Android 15 or newer.
- `permissions_connect_denied` refuses connection access twice, checks the
  change in Android's rationale flag and captures the settings guidance.
- `permissions_revoked` revokes scan access and relaunches the app. It then
  grants scan access while the activity is in the background and verifies
  that the same process picks up the change on returning to the app.

To use the fixture independently, start an emulator, run
`uv run --python 3.12 android-test-app/fixtures/heart_rate.py` from the repository
root and scan for `Bluey HRM`. Press Enter in the terminal to disconnect and stop.

## How it runs

The runner builds the existing GameActivity APK with Bluey-UI's `android-test`
feature. This selects OpenGL ES to avoid Vulkan driver crashes on the emulator
and reports egui control positions and BLE events to logcat. Regular Android
builds continue to use Vulkan.

Each test boots a read-only headless emulator, installs the APK, sets the
scenario's permissions and sends touches through the emulator's gRPC API.
The dialog tests use fresh installs and tap Android's permission controller
on the emulator. The scan and GATT smoke tests start with grants in place.
Revocation and external grant changes use ADB. Each test stops its own
emulator. Inspect
`target/android-test-app/<test name>/` for `markers.log` and diagnostic
screenshots. The permission tests also save system dialog hierarchies and grant
checks. The test APK and JNI libraries are under `target/android-test-app/`.
