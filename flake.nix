{
  description = "Delphi — Self-hosted Search, Agent RAG, Associative Graph, Decision-Model Judge, and Personal Recommendation engine on Go + PostgreSQL 18";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";
  };

  outputs =
    {
      self,
      nixpkgs,
    }:
    let
      supportedSystems = [
        "aarch64-darwin"
        "x86_64-linux"
        "aarch64-linux"
      ];

      forAllSystems =
        f:
        nixpkgs.lib.genAttrs supportedSystems (
          system:
          f {
            inherit system;
            pkgs = nixpkgs.legacyPackages.${system};
          }
        );
    in
    {
      devShells = forAllSystems (
        { pkgs, ... }:
        {
          default = pkgs.mkShell {
            name = "delphi";
            packages = with pkgs; [
              go
              gopls
              oapi-codegen
              go-task
              gitleaks
              git
              jq
              curl
              postgresql_18
              nodejs_22
              python3
              uv
              beamPackages.elixir
              nixfmt
            ];
          };
        }
      );

      formatter = forAllSystems ({ pkgs, ... }: pkgs.nixfmt);
    };
}
