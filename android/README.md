# Rock

Rock is Portal on a phone: one WebView showing `https://portal.decent.dev`
exactly as a browser would, plus what a browser tab cannot give the page on
its own -- the microphone and camera grants it asks for, a file picker for
its attach button, and a foreground service with a wake lock and Bluetooth
headset routing so a voice session keeps running with the screen off. There
is no native UI and no local state; rooms, the voice lane and settings live
in the page and its storage. `PORTAL_URL` in `app/build.gradle.kts` is the
only knob.

```sh
./build.sh                  # debug APK via the flake's android devshell
./build.sh --install        # ... and adb install it
nix build ..#android        # the same, sandboxed: result/rock.apk
nix build ..#android-deps   # re-record deps.json after a dependency change
```

Pull down while the page is at its top to reload it from the server; a
deploy of Portal otherwise reaches the app on its next open.

The debug keystore is checked in so every build installs over the last.
The served copy is <https://rock.decent.dev/rock.apk> (tailnet only, like
Portal itself).
