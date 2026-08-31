{
  lib,
  stdenvNoCC,
  python3,
  nodejs,
  makeWrapper,
  defaultServer ? null,
}:
let
  pythonEnv = python3.withPackages (ps: [ ps.websockets ]);
in
stdenvNoCC.mkDerivation {
  pname = "portal";
  version = "0.1.0";

  src = builtins.path {
    path = ./.;
    name = "portal-src";
  };

  nativeBuildInputs = [ makeWrapper ];

  dontConfigure = true;
  dontBuild = true;

  doCheck = true;
  checkPhase = ''
    runHook preCheck
    if grep -rnE --include='*.html' --include='*.js' --include='*.mjs' \
      'speechSynthesis|SpeechRecognition' .; then
      echo 'browser speech APIs are forbidden: TTS/ASR must come from the /realtime upstream' >&2
      exit 1
    fi
    ${nodejs}/bin/node --test tests-node/bridge.test.mjs tests-node/frames.test.mjs
    runHook postCheck
  '';

  installPhase = ''
    runHook preInstall

    mkdir -p $out/share/portal
    cp -r static/. $out/share/portal/
    install -Dm444 server.py $out/libexec/portal/server.py
    install -Dm444 trajectory.py $out/libexec/portal/trajectory.py
    install -Dm444 tui.py $out/libexec/portal/tui.py
    install -Dm444 portal_mcp.py $out/libexec/portal/portal_mcp.py

    makeWrapper ${pythonEnv}/bin/python $out/bin/portal-server \
      --add-flags $out/libexec/portal/server.py \
      --set-default PORTAL_STATIC_DIR $out/share/portal

    makeWrapper ${pythonEnv}/bin/python $out/bin/portal-mcp \
      --add-flags $out/libexec/portal/portal_mcp.py \
      ${lib.optionalString (
        defaultServer != null
      ) "--set-default PORTAL_MCP_SERVER ${lib.escapeShellArg defaultServer}"}

    makeWrapper ${lib.getExe nodejs} $out/bin/portal \
      --add-flags $out/share/portal/connect.mjs \
      ${lib.optionalString (
        defaultServer != null
      ) "--set-default PORTAL_SERVER ${lib.escapeShellArg defaultServer}"}

    runHook postInstall
  '';

  passthru = { inherit pythonEnv; };

  meta = {
    description = "Live voice-to-text and agent chat over a single-port WebSocket server";
    mainProgram = "portal-server";
    license = lib.licenses.agpl3Only;
    platforms = lib.platforms.unix;
  };
}
