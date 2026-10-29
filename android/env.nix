# The Android build environment behind Rock, shared by every Android app in
# the tree (locationtracker, new-garden): one android-nixpkgs instance, one
# SDK recipe, one JDK/gradle pair, and gradle's offline dependency fetcher
# pinned to IPv4 because dl.google.com answers 404 over IPv6 from some
# networks while gradle, which picks IPv4 itself, never notices.
{
  pkgs,
  nixpkgs,
  androidOverlay,
}:
let
  inherit (pkgs) lib;
  androidPkgs = import nixpkgs {
    inherit (pkgs.stdenv.hostPlatform) system;
    overlays = [
      (_: prev: {
        stdenv = prev.stdenv // {
          inherit (prev.stdenv.hostPlatform) isLinux isDarwin;
        };
      })
      androidOverlay
    ];
    config = {
      allowUnfree = true;
      android_sdk.accept_license = true;
    };
  };
  mkSdk = androidPkgs.androidSdk;
  sdk = mkSdk (
    s: with s; [
      cmdline-tools-19-0
      build-tools-35-0-0
      build-tools-36-0-0
      build-tools-37-0-0
      platform-tools
      platforms-android-36
      platforms-android-37-0
    ]
  );
  jdk = pkgs.jdk17;
  gradle = pkgs.gradle_9;
  javaEnv = sdk: ''
    export ANDROID_HOME="${sdk}/share/android-sdk"
    export ANDROID_SDK_ROOT="$ANDROID_HOME"
    export JAVA_HOME="${jdk.home}"
  '';
  pathExport =
    buildTools:
    ''export PATH="$ANDROID_HOME/cmdline-tools/latest/bin:$ANDROID_HOME/platform-tools${
      lib.optionalString (buildTools != null) ":$ANDROID_HOME/build-tools/${buildTools}"
    }:$JAVA_HOME/bin:$PATH"'';
  gradleQuiet = sdk: buildTools: ''
    export HOME=$(mktemp -d)
    export ANDROID_USER_HOME="$HOME/.android"
    export ANDROID_SDK_HOME="$HOME"
    mkdir -p "$ANDROID_USER_HOME"
    ${javaEnv sdk}
    ${pathExport buildTools}
    export GRADLE_USER_HOME=$(mktemp -d)
    export TMPDIR=$(mktemp -d)
    export GRADLE_OPTS="-Xmx4g -Djava.io.tmpdir=$TMPDIR -Dorg.gradle.native.dir=$TMPDIR/native -Dorg.gradle.daemon=false -Dorg.gradle.parallel=false -Dorg.gradle.workers.max=1 -Dorg.gradle.vfs.watch=false -Dorg.gradle.unsafe.watch-fs=false"
    mkdir -p $TMPDIR/native
    printf 'org.gradle.daemon=false\norg.gradle.parallel=false\norg.gradle.workers.max=1\norg.gradle.vfs.watch=false\n' > "$GRADLE_USER_HOME/gradle.properties"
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
  compressDepsJson = "${nixpkgs}/pkgs/development/tools/build-managers/gradle/compress-deps-json.py";
in
{
  inherit
    androidPkgs
    mkSdk
    sdk
    jdk
    gradle
    javaEnv
    pathExport
    gradleQuiet
    fetchGradleDeps
    compressDepsJson
    ;
}
