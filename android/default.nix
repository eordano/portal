# The Rock APK: Portal's page in a WebView. Built offline from deps.json (a
# gradle dependency manifest recorded by `nix build .#android-deps`) with the
# Android SDK from android-nixpkgs. Everything Google serves is fetched over
# IPv4: dl.google.com answers 404 over IPv6 from some networks while gradle,
# which picks IPv4 itself, never notices.
{
  pkgs,
  nixpkgs,
  androidOverlay,
}:
let
  inherit (pkgs) lib;
  system = pkgs.stdenv.hostPlatform.system;
  androidPkgs = import nixpkgs {
    inherit system;
    overlays = [ androidOverlay ];
    config = {
      allowUnfree = true;
      android_sdk.accept_license = true;
    };
  };
  sdk = androidPkgs.androidSdk (
    s: with s; [
      cmdline-tools-19-0
      build-tools-35-0-0
      build-tools-36-0-0
      platform-tools
      platforms-android-36
    ]
  );
  javaEnv = ''
    export ANDROID_HOME="${sdk}/share/android-sdk"
    export ANDROID_SDK_ROOT="$ANDROID_HOME"
    export JAVA_HOME="${pkgs.jdk17.home}"
    export PATH="$ANDROID_HOME/cmdline-tools/latest/bin:$ANDROID_HOME/platform-tools:$ANDROID_HOME/build-tools/36.0.0:$JAVA_HOME/bin:$PATH"
  '';
  fetchurlIpv4 =
    args: pkgs.fetchurl (args // { curlOptsList = (args.curlOptsList or [ ]) ++ [ "-4" ]; });
  mitmCacheIpv4 = pkgs.mitm-cache.overrideAttrs (o: {
    passthru = (o.passthru or { }) // {
      fetch = pkgs.callPackage "${nixpkgs}/pkgs/by-name/mi/mitm-cache/fetch.nix" {
        fetchurl = fetchurlIpv4;
      };
    };
  });
  fetchGradleDeps =
    pkgs.callPackage "${nixpkgs}/pkgs/development/tools/build-managers/gradle/fetch-deps.nix"
      {
        mitm-cache = mitmCacheIpv4;
      };
  src = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      ./build.gradle.kts
      ./settings.gradle.kts
      ./gradle.properties
      ./debug.keystore
      ./app/build.gradle.kts
      ./app/proguard-rules.pro
      ./app/src
    ];
  };
  gradleQuiet = ''
    export HOME=$(mktemp -d)
    export ANDROID_USER_HOME="$HOME/.android"
    export ANDROID_SDK_HOME="$HOME"
    mkdir -p "$ANDROID_USER_HOME"
    ${javaEnv}
    export GRADLE_USER_HOME=$(mktemp -d)
    export TMPDIR=$(mktemp -d)
    export GRADLE_OPTS="-Xmx4g -Djava.io.tmpdir=$TMPDIR -Dorg.gradle.native.dir=$TMPDIR/native -Dorg.gradle.daemon=false -Dorg.gradle.parallel=false -Dorg.gradle.workers.max=1 -Dorg.gradle.vfs.watch=false -Dorg.gradle.unsafe.watch-fs=false"
    mkdir -p $TMPDIR/native
    printf 'org.gradle.daemon=false\norg.gradle.parallel=false\norg.gradle.workers.max=1\norg.gradle.vfs.watch=false\n' > "$GRADLE_USER_HOME/gradle.properties"
  '';
  gradleFlags = ''-Pandroid.aapt2FromMavenOverride="$ANDROID_HOME/build-tools/35.0.0/aapt2" --no-daemon --max-workers=1 --no-parallel --console=plain'';
  depsHash = "sha256-QgJy7ZOulynuW4OqQmkYL5OxXTB40RJuUgt12nIv6Jk=";

  apk = pkgs.stdenv.mkDerivation rec {
    pname = "rock";
    version = "0.2.1";
    inherit src;
    nativeBuildInputs = [
      sdk
      pkgs.jdk17
      pkgs.gradle_9
    ];
    mitmCache = fetchGradleDeps {
      pkg = apk;
      data = ./deps.json;
      useBwrap = false;
    };
    buildPhase = ''
      ${gradleQuiet}
      cp -a $mitmCache/. $GRADLE_USER_HOME/
      chmod -R u+w $GRADLE_USER_HOME
      gradle :app:assembleDebug ${gradleFlags} --stacktrace
    '';
    installPhase = ''
      mkdir -p $out
      cp app/build/outputs/apk/debug/app-debug.apk $out/rock.apk
    '';
    passthru = {
      inherit sdk depsUpdate;
    };
  };

  # Re-record deps.json: `nix build .#android-deps` fails with the new hash
  # on a dependency change; pin it in depsHash, build again, copy the result
  # over deps.json. Record on a builder with IPv4 reach to dl.google.com:
  # the recording proxy is not IPv4-pinned, and dl.google.com 404s over IPv6.
  depsUpdate =
    let
      initDeps = pkgs.writeText "init-deps.gradle" ''
        gradle.projectsLoaded {
          rootProject.allprojects {
            tasks.register("nixDownloadDeps") {
              doLast { t ->
                def p = t.project
                def resolveAll = { container ->
                  container.findAll{it.canBeResolved}.each { c ->
                    try { c.resolve() } catch (Throwable th) {
                      println "[init-deps] skipping " + c.name + ": " + th.message
                    }
                  }
                }
                resolveAll(p.configurations)
                resolveAll(p.buildscript.configurations)
              }
            }
          }
        }
      '';
      compress = "${nixpkgs}/pkgs/development/tools/build-managers/gradle/compress-deps-json.py";
    in
    pkgs.stdenvNoCC.mkDerivation {
      name = "rock-deps.json";
      inherit src;
      nativeBuildInputs = with pkgs; [
        cacert
        coreutils
        openssl
        curl
        jq
        procps
        gradle_9
        jdk17
        sdk
        python3
        mitm-cache
      ];
      buildPhase = ''
        ${gradleQuiet}
        MITM_DIR=$(mktemp -d)
        pushd "$MITM_DIR" >/dev/null
        openssl genrsa -out ca.key 2048
        openssl req -x509 -new -nodes -key ca.key -sha256 -days 1 -out ca.cer -subj "/CN=mitm-cache"
        MITM_HOST=127.0.0.1
        MITM_PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
        MITM_ADDR="$MITM_HOST:$MITM_PORT"
        mitm-cache -l"$MITM_ADDR" record \
          --reject '\.(md5|sha(1|256|512:?):?)$' \
          --forget-redirects-from '.*' \
          --record-text '/maven-metadata\.xml$' >mitm.log 2>&1 &
        MITM_PID=$!
        popd >/dev/null
        for i in $(seq 1 40); do
          kill -0 "$MITM_PID" 2>/dev/null || { cat "$MITM_DIR/mitm.log"; exit 1; }
          curl -so/dev/null "$MITM_ADDR" && break
          sleep 0.5
        done
        KEYSTORE="$MITM_DIR/keystore.jks"
        cp -L "$JAVA_HOME/lib/security/cacerts" "$KEYSTORE"
        chmod u+w "$KEYSTORE"
        keytool -import -noprompt -trustcacerts -alias mitmcache -file "$MITM_DIR/ca.cer" \
          -keystore "$KEYSTORE" -storepass changeit >/dev/null
        set +e
        command gradle nixDownloadDeps :app:assembleDebug --init-script ${initDeps} ${gradleFlags} \
          -Dorg.gradle.daemon=false -Dorg.gradle.workers.max=1 \
          -Dhttp.proxyHost="$MITM_HOST" -Dhttp.proxyPort="$MITM_PORT" \
          -Dhttps.proxyHost="$MITM_HOST" -Dhttps.proxyPort="$MITM_PORT" \
          -Djavax.net.ssl.trustStore="$KEYSTORE" -Djavax.net.ssl.trustStorePassword=changeit
        echo "(gradle exit $? -- non-zero is fine once the URLs were captured)"
        set -e
        kill -INT "$MITM_PID" 2>/dev/null || true
        for i in $(seq 1 60); do
          if [ -f "$MITM_DIR/out.json" ] && jq -e 1 "$MITM_DIR/out.json" >/dev/null 2>&1; then
            echo "=== mitm captured $(jq 'keys | length' "$MITM_DIR/out.json") URLs ==="
            python3 ${compress} "$MITM_DIR/out.json" deps.json
            break
          fi
          sleep 1
        done
        test -s deps.json || { tail -n 30 "$MITM_DIR/mitm.log"; exit 1; }
      '';
      installPhase = "cp deps.json $out";
      outputHashMode = "flat";
      outputHashAlgo = "sha256";
      outputHash = depsHash;
    };

  devShell = pkgs.mkShell {
    packages = [
      sdk
      pkgs.jdk17
      pkgs.gradle_9
    ];
    shellHook = javaEnv;
  };
in
{
  inherit
    apk
    depsUpdate
    devShell
    sdk
    ;
}
