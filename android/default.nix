# The Rock APK: Portal's page in a WebView. Built offline from deps.json (a
# gradle dependency manifest recorded by `nix build .#android-deps`) with the
# shared Android environment from ./env.nix.
{
  pkgs,
  androidEnv,
}:
let
  inherit (pkgs) lib;
  inherit (androidEnv)
    sdk
    jdk
    gradle
    fetchGradleDeps
    compressDepsJson
    ;
  buildTools = "36.0.0";
  javaEnv = androidEnv.javaEnv sdk + androidEnv.pathExport buildTools;
  gradleQuiet = androidEnv.gradleQuiet sdk buildTools;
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
  gradleFlags = ''-Pandroid.aapt2FromMavenOverride="$ANDROID_HOME/build-tools/35.0.0/aapt2" --no-daemon --max-workers=1 --no-parallel --console=plain'';
  depsHash = "sha256-pl6CKcX69xdeC7fj71niCnDSgk5rPCktk5B+HSjjlBk=";

  apk = pkgs.stdenv.mkDerivation rec {
    pname = "rock";
    version = "0.2.2";
    inherit src;
    nativeBuildInputs = [
      sdk
      jdk
      gradle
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
    in
    pkgs.stdenvNoCC.mkDerivation {
      name = "rock-deps.json";
      inherit src;
      nativeBuildInputs = [
        pkgs.cacert
        pkgs.coreutils
        pkgs.openssl
        pkgs.curl
        pkgs.jq
        pkgs.procps
        gradle
        jdk
        sdk
        pkgs.python3
        pkgs.mitm-cache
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
          --reject '\.(md5|sha(1|256|512:?):?)$|/(group|master)-index\.xml$|/play-sdk/index/' \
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
            python3 ${compressDepsJson} "$MITM_DIR/out.json" deps.json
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
      jdk
      gradle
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
