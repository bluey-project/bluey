#!/bin/bash
# Build Bluey-UI, then install and launch it on an iOS simulator.
#
# Usage: ios/run-simulator.sh [device name or UDID]
#
# Without an argument this uses the simulator that is already booted.
set -euo pipefail

cd "$(dirname "$0")/.."

device="${1:-booted}"
bundle_id="io.github.bluey-project.blueyui"

case "$(uname -m)" in
    arm64) target=aarch64-apple-ios-sim ;;
    *) target=x86_64-apple-ios ;;
esac

# Keep in sync with MinimumOSVersion in Info.plist
export IPHONEOS_DEPLOYMENT_TARGET=15.0

target_dir="${CARGO_TARGET_DIR:-target}"
cargo build --bin bluey-ui --features desktop --target "$target" --target-dir "$target_dir"

app="$target_dir/$target/debug/Bluey-UI.app"
mkdir -p "$app"
cp "$target_dir/$target/debug/bluey-ui" ios/Info.plist "$app/"
codesign --force --sign - "$app"

if [ "$device" != booted ]; then
    # Boots the device if necessary and waits for it to be ready
    xcrun simctl bootstatus "$device" -b
fi

xcrun simctl install "$device" "$app"
# simctl passes SIMCTL_CHILD_ variables on to the app
SIMCTL_CHILD_RUST_LOG="${RUST_LOG:-warn}" \
    xcrun simctl launch --console-pty --terminate-running-process "$device" "$bundle_id"
