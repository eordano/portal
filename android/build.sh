#!/usr/bin/env bash
# Build the Rock APK with the SDK and gradle from the portal flake's android
# devshell (no gradle wrapper needed). `--install [-s SERIAL]` pushes it to a
# phone with adb. The sandboxed equivalent is `nix build .#android` in ../.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
if [ -z "${ANDROID_HOME:-}" ]; then
  exec nix develop "$here/..#android" --command "$0" "$@"
fi
cd "$here"
echo "sdk.dir=$ANDROID_HOME" > local.properties
gradle :app:assembleDebug -Pandroid.aapt2FromMavenOverride="$ANDROID_HOME/build-tools/36.0.0/aapt2" --console=plain
apk=app/build/outputs/apk/debug/app-debug.apk
ls -l "$apk"
if [ "${1:-}" = "--install" ]; then
  shift
  adb "$@" install -r "$apk"
fi
