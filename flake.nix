{
  description = "Journal, snapshot store and queries for Apache Pekko Persistence on ScyllaDB";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-parts.url = "github:hercules-ci/flake-parts";
    # Locks every Scala dependency in the repo.nix files.
    sbtix.url = "github:natural-transformation/sbtix/v2.0.1";
    sbtix.inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs = inputs@{ nixpkgs, flake-parts, ... }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" ];
      perSystem = { inputs', system, ... }:
      let
        jdk21-overlay = self: super: {
          jdk = super.jdk21;
          jre = super.jdk21;
          sbt = super.sbt.override { jre = super.jdk21; };
        };
        newPkgs = import nixpkgs {
          inherit system;
          overlays = [ jdk21-overlay ];
        };
        sbtixLib = newPkgs.callPackage "${inputs.sbtix}/plugin/nix-exprs/sbtix.nix" {
          jdk = newPkgs.jdk;
          jre = newPkgs.jdk;
        };
        # Every dependency comes from these locks. Run sbtix-gen to update them after a change of the build.
        sbtBuild = {
          src = sbtixLib.withoutSbtOutput (newPkgs.lib.cleanSource ./.);
          repo = map import [
            ./repo.nix
            ./core/repo.nix
            ./integration-tests/repo.nix
            ./project/repo.nix
            ./project/project/repo.nix
          ];
        };
      in {
        devShells.default = newPkgs.mkShell {
          nativeBuildInputs = with newPkgs; [
            sbt
            jdk
            inputs'.sbtix.packages.sbtix
            # The integration tests run ScyllaDB in a container.
            docker-client
          ] ++ nixpkgs.lib.optionals newPkgs.stdenv.isDarwin [ colima ];
          # Give sbt a larger heap to avoid OOM during Scala 3 compilation.
          SBT_OPTS = "-Xms1g -Xmx4g -XX:MaxMetaspaceSize=1g";
        };

        # The library, in the layout of a local Ivy repository.
        packages.default = sbtixLib.buildSbtLibrary (sbtBuild // { name = "pekko-scylladb"; });

        # The integration tests need a ScyllaDB, so they can't run in the Nix sandbox.
        checks.unit-tests = sbtixLib.buildSbtProject (sbtBuild // {
          name = "pekko-scylladb-unit-tests";
          # sbt talks to the JVM of the tests over a local port, and some tests open one. The sandbox of macOS forbids that.
          __darwinAllowLocalNetworking = true;
          installPhase = ''
            sbt --server core/test
            touch $out
          '';
        });
      };
    };
}
