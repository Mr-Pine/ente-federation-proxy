{
  description = "Shows albums from other Ente servers in your own Ente apps";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAllSystems (
        pkgs:
        let
          inherit (pkgs) lib;

          ente-federation-proxy = pkgs.rustPlatform.buildRustPackage {
            pname = "ente-federation-proxy";
            version = (lib.importTOML ./Cargo.toml).package.version;

            src = lib.fileset.toSource {
              root = ./.;
              fileset = lib.fileset.unions [
                ./Cargo.toml
                ./Cargo.lock
                ./src
              ];
            };
            cargoLock = {
              lockFile = ./Cargo.lock;
              # One entry covers all crates from the Ente repository. Changes with its `rev`.
              outputHashes."ente-core-0.0.0" = "sha256-Xu2GbSaGfsJJQNFyZ7c6vkGHyoXQO2qIHv9pBZwqwRo=";
            };

            # nixpkgs links these from the system instead of building the vendored copies
            nativeBuildInputs = [ pkgs.pkg-config ];
            buildInputs = [
              pkgs.aws-lc
              pkgs.sqlite
            ];

            # The HTTP clients can't be created without certificates.
            nativeCheckInputs = [ pkgs.cacert ];

            meta.mainProgram = "ente-federation-proxy";
          };
        in
        {
          inherit ente-federation-proxy;
          default = ente-federation-proxy;
        }
      );

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          inputsFrom = [ self.packages.${pkgs.stdenv.hostPlatform.system}.default ];
          packages = [
            pkgs.clippy
            pkgs.rustfmt
            pkgs.sqlite
          ];
        };
      });
    };
}
