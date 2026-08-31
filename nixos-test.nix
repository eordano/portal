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

    # Each body is fetched to a file and grepped there, never piped into
    # `grep -q`: the page is well past a pipe buffer, so grep exits on the
    # first line, curl dies of EPIPE and the check fails (curl 23) over a
    # page that was served perfectly. That is a race on the page's size,
    # which is exactly the thing most likely to change.
    def serves(path, pattern):
        machine.succeed(f"curl -sf http://127.0.0.1:8080{path} -o /tmp/body")
        machine.succeed(f"grep -q {pattern} /tmp/body")

    serves("/_health", "ok")
    serves("/", "'<html'")
    serves("/talk.html", "portal-dictation.js")
    serves("/portal-defaults.js", "'wss://stt.invalid'")
    machine.fail("curl -sf http://127.0.0.1:8080/../server.py")
  '';
}
