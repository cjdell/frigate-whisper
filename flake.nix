{
  description = "frigate-whisper: VAD + whisper.cpp transcription of Frigate outdoor camera audio (Rust)";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";

  outputs = { self, nixpkgs }:
    let
      system = "x86_64-linux";
      pkgs = import nixpkgs { inherit system; };
    in
    {
      packages.${system} = {
        default = pkgs.rustPlatform.buildRustPackage {
          pname = "frigate-whisper";
          version = "0.1.0";
          src = self;
          cargoLock.lockFile = ./Cargo.lock;

          meta = with pkgs.lib; {
            description = "VAD + whisper transcription of Frigate outdoor camera recordings (batch processor + web UI)";
            license = licenses.mit;
            mainProgram = "fw-transcribe";
          };
        };
      };

      devShells.${system}.default = pkgs.mkShell {
        packages = with pkgs; [ cargo rustc rustfmt clippy ];
      };
    };
}
