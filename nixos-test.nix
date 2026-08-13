{ pkgs, self }:

pkgs.testers.runNixOSTest {
  name = "portal-serve";

  nodes.machine =
    { ... }:
    {
      imports = [ self.nixosModules.default ];

      services.portal = {
        enable = true;
        address = "127.0.0.1";
        port = 8080;
        speachesUrl = "wss://stt.invalid/v1/realtime?intent=transcription";
      };

      environment.systemPackages = [ pkgs.curl ];
    };

  testScript = ''
    machine.wait_for_unit("portal.service")
    machine.wait_for_open_port(8080)

    machine.succeed("curl -sf http://127.0.0.1:8080/_health | grep -q ok")
    machine.succeed("curl -sf http://127.0.0.1:8080/ | grep -qi '<html'")
    machine.succeed("curl -sf http://127.0.0.1:8080/talk.html | grep -q portal-dictation.js")
    machine.succeed("curl -sf http://127.0.0.1:8080/portal-defaults.js | grep -q 'wss://stt.invalid'")
    machine.fail("curl -sf http://127.0.0.1:8080/../server.py")
  '';
}
