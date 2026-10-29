{
  description = "portal - live voice-to-text and agent chat over one WebSocket port";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  inputs.android-nixpkgs.url = "github:tadfisher/android-nixpkgs/3f203aeebc5a28fff07902a5dc62cbf033985260";

  outputs =
    {
      self,
      nixpkgs,
      android-nixpkgs,
    }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
      forAll = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
      mkAndroidEnv =
        pkgs:
        import ./android/env.nix {
          inherit pkgs nixpkgs;
          androidOverlay = android-nixpkgs.overlays.default;
        };
      # The Android app, Linux only: the SDK derivations are Linux builds.
      android =
        pkgs:
        nixpkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux (
          import ./android {
            inherit pkgs;
            androidEnv = mkAndroidEnv pkgs;
          }
        );
    in
    {
      lib = {
        inherit mkAndroidEnv;
      };

      packages = forAll (
        pkgs:
        rec {
          portal = pkgs.callPackage ./. { };
          default = portal;
        }
        // nixpkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
          android = (android pkgs).apk;
          android-deps = (android pkgs).depsUpdate;
        }
      );

      devShells = forAll (
        pkgs:
        {
          default = pkgs.mkShell {
            packages = [
              (pkgs.python3.withPackages (ps: [ ps.websockets ]))
              pkgs.nodejs_26
            ];
          };
        }
        // nixpkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
          android = (android pkgs).devShell;
        }
      );

      checks = forAll (
        pkgs:
        {
          package = self.packages.${pkgs.stdenv.hostPlatform.system}.portal;

          tests =
            pkgs.runCommand "portal-tests"
              {
                nativeBuildInputs = [
                  self.packages.${pkgs.stdenv.hostPlatform.system}.portal.pythonEnv
                  pkgs.nodejs_26
                ];
              }
              ''
                cp -r ${
                  nixpkgs.lib.fileset.toSource {
                    root = ./.;
                    fileset = nixpkgs.lib.fileset.unions [
                      ./server.py
                      ./portal_mcp.py
                      ./tui.py
                      ./trajectory.py
                      ./static
                      ./tests
                      ./wire
                    ];
                  }
                } src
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
