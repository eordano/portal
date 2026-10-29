# Rock

Rock is Portal on a phone: one WebView showing your Portal server
exactly as a browser would, plus what a browser tab cannot give the page on
its own -- the microphone and camera grants it asks for, a file picker for
its attach button, and a foreground service with a wake lock and Bluetooth
headset routing so a voice session keeps running with the screen off. There
is no native UI and no local state; rooms, the voice lane and settings live
in the page and its storage. The `PORTAL_URL` environment variable at build
time is the only knob (default `https://portal.example.org`).

```sh
PORTAL_URL=https://portal.example.org ./build.sh  # debug APK via the flake's android devshell
./build.sh --install        # ... and adb install it
nix build ..#android        # the same, sandboxed: result/rock.apk
nix build ..#android-deps   # re-record deps.json after a dependency change
```

Settings -> Room -> Reload Portal fetches a fresh copy of the page from the
server; a deploy of Portal otherwise reaches the app on its next open. There
is no pull-to-refresh: Portal scrolls an inner element, so the WebView always
reports `scrollY == 0` and every downward drag read as a pull.

The debug keystore is checked in so every build installs over the last.
The sandboxed build reads `PORTAL_URL` from the derivation:
`packages.android.overrideAttrs { PORTAL_URL = "https://portal.example.org"; }`.
