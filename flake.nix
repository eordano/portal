{
  description = "portal - live voice-to-text and agent chat over one WebSocket port";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
      forAll = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAll (pkgs: rec {
        portal = pkgs.callPackage ./. { };
        default = portal;
      });

      devShells = forAll (pkgs: {
        default = pkgs.mkShell {
          packages = [
            (pkgs.python3.withPackages (ps: [ ps.websockets ]))
            pkgs.nodejs
          ];
        };
      });

      checks = forAll (
        pkgs:
        {
          package = self.packages.${pkgs.stdenv.hostPlatform.system}.portal;

          tests =
            pkgs.runCommand "portal-tests"
              {
                nativeBuildInputs = [
                  self.packages.${pkgs.stdenv.hostPlatform.system}.portal.pythonEnv
                ];
              }
              ''
                cp -r ${./.} src
                chmod -R u+w src
                cd src
                python3 -m unittest discover -s tests -t tests
                touch $out
              '';
        }
        // nixpkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
          serve = import ./nixos-test.nix { inherit pkgs self; };
        }
      );

      nixosModules.default = import ./module.nix;
    };
}
