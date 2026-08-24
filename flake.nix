{
  description = "frigate-whisper: VAD + whisper.cpp transcription of Frigate outdoor camera audio (Rust)";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";
    # crane separates dependency compilation from our workspace crates:
    # all third-party crates compile once into the `deps` derivation, and
    # ordinary re-builds (src/*.rs changes) only recompile fw-transcribe /
    # fw-web themselves. Saves minutes per rebuild. (crane has no inputs of
    # its own; it uses whatever nixpkgs we pass to `mkLib` below.)
    crane.url = "github:ipetkov/crane";
  };

  outputs = { self, nixpkgs, crane }:
    let
      system = "x86_64-linux";
      pkgs = import nixpkgs { inherit system; };

      craneLib = crane.mkLib pkgs;

      common = {
        src = self;
        pname = "frigate-whisper";
        version = "0.1.0";
      };

      # All third-party dependencies, compiled once. Only Cargo.toml /
      # Cargo.lock changes invalidate this (crane builds it from a dummy
      # project that omits our source), so editing src/*.rs does not
      # recompile the dependency tree.
      deps = craneLib.buildDepsOnly (common // {
        pname = "frigate-whisper-deps";
      });

      package = craneLib.buildPackage (common // {
        cargoArtifacts = deps;
        meta = with pkgs.lib; {
          description = "VAD + whisper transcription of Frigate outdoor camera recordings (batch processor + web UI)";
          license = licenses.mit;
          mainProgram = "fw-transcribe";
        };
      });
    in
    {
      packages.${system} = {
        default = package;
        inherit deps;
      };

      devShells.${system}.default = pkgs.mkShell {
        packages = with pkgs; [ cargo rustc rustfmt clippy ];
      };
    };
}
