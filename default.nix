{
  lib,
  stdenvNoCC,
  python3,
  makeWrapper,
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

  installPhase = ''
    runHook preInstall

    mkdir -p $out/share/portal
    cp -r static/. $out/share/portal/
    install -Dm444 server.py $out/libexec/portal/server.py

    makeWrapper ${pythonEnv}/bin/python $out/bin/portal-server \
      --add-flags $out/libexec/portal/server.py \
      --set-default PORTAL_STATIC_DIR $out/share/portal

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
