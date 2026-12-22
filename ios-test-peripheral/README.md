# iOS test peripheral

An iOS / iPadOS app that acts as a Bluetooth device with a known set of services,
for testing Bluey against real hardware. It advertises as `BlueyTest`, with:

- a simulated heart rate monitor, which also works with the `heart-rate-monitor`
  example
- characteristics to read, write and subscribe to
- notifications and indications that carry a counter, so lost values show up
- a characteristic that refuses all reads and writes
- an L2CAP channel that either echoes or sends a known pattern, and a characteristic
  with its PSM

The full layout is documented in [App.swift](BlueyPeripheral/App.swift).

# Installing

This needs Xcode, and a device running iOS 16 or later with Developer Mode
enabled. The simulator doesn't support Bluetooth. A free Apple account is enough,
but its apps stop opening after 7 days and then need reinstalling.

Open `BlueyPeripheral.xcodeproj`, select your team under Signing & Capabilities,
then run the app on your device. To use the command line instead, run these from
`ios-test-peripheral`:

```bash
xcrun devicectl list devices
xcodebuild -project BlueyPeripheral.xcodeproj -scheme BlueyPeripheral \
    -destination "id=<device UDID>" -derivedDataPath build \
    DEVELOPMENT_TEAM=<team ID> \
    -allowProvisioningUpdates -allowProvisioningDeviceRegistration build
xcrun devicectl device install app --device <device UDID> \
    build/Build/Products/Debug-iphoneos/BlueyPeripheral.app
```

With a free account, you may need to trust the developer on the device, under
Settings > General > VPN & Device Management. If the bundle identifier is
already registered to another team, add
`PRODUCT_BUNDLE_IDENTIFIER=<your identifier>` to the `xcodebuild` command.

# Running the tests

Open the app, allow Bluetooth, and keep it on screen. Then run this on another
machine, from the root of the repository:

```bash
cargo run -p bluey --example gatt-test
```

The device may be listed by its own name instead of `BlueyTest`, particularly if
you've connected to it before. The `scan` example shows the names, and you can
choose one with `--name`:

```bash
cargo run -p bluey --example gatt-test -- --name "My iPad"
```

With the app running on two devices, this checks that Bluey keeps them separate
while connected to both:

```bash
cargo run -p bluey --example gatt-test -- --two
```

Both exit with an error if any check fails. They have been run on macOS,
Linux, Windows, [in Chrome](../bluey-web-test/README.md), and
[on Android](../android-test-app/README.md) with a simulated peripheral. They have not
been run with two devices yet.
