# frigate-whisper

VAD + speech transcription of Frigate outdoor-camera audio, with a web UI.

For every recording segment of the configured cameras, the **`fw-transcribe`**
batch job:

1. `ffprobe` — verify the segment has an audio track (recordings made before
   audio was enabled in Frigate are video-only and are skipped, not failed)
2. `ffmpeg` — extract a mono 16 kHz WAV
3. silero VAD (`whisper-vad-speech-segments`) — locate speech segments
4. merge close speech segments and pad with a small margin
5. per speech segment:
   - a playable clip mp4 (video + audio) for the web UI
   - an animated GIF thumbnail generated from the clip's frames
   - a `whisper-cli` transcription (best effort)
6. upsert snippet records into `snippets.json` and mark the file as processed

Transcription runs on **CPU only** (whisper.cpp); nothing leaves the server.
Runs are incremental — only new/unchanged recordings are processed, deduped by
file mtime+size, and single-flight locked so the timer and a manual "run now"
never overlap.

**`fw-web`** (axum) serves the snippet browser: date/time, best-effort text,
GIF thumbnails, playable clips (HTTP Range supported), camera filter + text
search, live run status, and a "Run transcription now" button that starts the
batch job (via sudoers, see the integration example below).

## Binaries

| Binary | Purpose |
|---|---|
| `fw-transcribe` | the batch job (meant to run under systemd timer / cron) |
| `fw-web` | HTTP server for the web UI and API |

## Requirements

- Frigate recordings with **audio enabled** (see [Enabling audio in
  Frigate](#enabling-audio-in-frigate)).
- A **PostgreSQL** database (snippets + processed-file tracking live there).
  Create it, e.g.: `CREATE USER frigate_whisper; CREATE DATABASE frigate_whisper OWNER frigate_whisper;`
  and pass the URL via `FW_DATABASE_URL`.
- `ffmpeg` / `ffprobe` and whisper.cpp binaries (`whisper-cli`,
  `whisper-vad-speech-segments`) on `PATH`.
- Network access on first run to download the whisper model
  (`ggml-small.en.bin`) and the silero VAD model (`ggml-silero-v6.2.0.bin`)
  from HuggingFace into the state dir.

On first start (and whenever a legacy `snippets.json` / `processed.json` is
newer than the last import) the tool imports that JSON state into Postgres, so
an upgrade from an older JSON-based version is seamless.

## Building

```console
$ nix build .#deps          # compile all third-party crates once (slow first time)
$ nix build .#default       # -> result/bin/fw-transcribe, result/bin/fw-web
                            #    (fast: reuses #deps, only rebuilds our crates)
$ nix develop               # cargo build / cargo run locally
```

The flake splits the build into two derivations via [crane]: `deps` compiles
all third-party crates (cargo dependencies) from a dummy project containing
only `Cargo.toml`/`Cargo.lock`, and `default` uses `cargoArtifacts = deps` so
ordinary re-builds — e.g. editing `src/*.rs` — only recompile the two
workspace binaries instead of the whole dependency tree. Only changes to
`Cargo.toml`/`Cargo.lock` force a dependency recompile.

[crane]: https://github.com/ipetkov/crane

## Configuration (environment variables)

All options are read from the environment; nothing is baked into the binary.

| Variable | Default | Description |
|---|---|---|
| `FW_DATABASE_URL` | *(required)* | PostgreSQL URL, e.g. `postgres://user:pass@127.0.0.1:5432/frigate_whisper?sslmode=disable` |
| `FW_STATE_DIR` | `/var/lib/frigate-whisper` | state + media output dir |
| `FW_RECORDINGS_DIR` | `/media/frigate/recordings` | Frigate recordings root (Frigate container default; set to your actual mount) |
| `FW_CAMERAS` | *(empty — required)* | space-separated camera names to transcribe (e.g. `front_door back_yard`) |
| `FW_MODEL` | `ggml-small.en.bin` | whisper model file (downloaded into `$FW_STATE_DIR/models` if missing) |
| `FW_THREADS` | `10` | whisper.cpp thread count |
| `FW_MAX_FILES` | `90` | segments processed per run (newest first) |
| `FW_MAX_RUN_SECONDS` | `1500` | run time budget |
| `FW_FRESH_AGE` | `65` | skip segments younger than this (s) — avoids the in-progress file |
| `FW_CLIP_PAD` | `0.35` | context seconds added around each speech segment |
| `FW_MERGE_GAP` | `1.2` | speech segments closer than this (s) are merged |
| `FW_MIN_SNIPPET` | `0.4` | drop snippets shorter than this (s) |
| `FW_GIF_MAX` | `4.0` | cap GIF length (s) |
| `FW_REPROCESS` | `0` | set `1` to ignore processed-file tracking |
| `FW_LOCK` | `$FW_STATE_DIR/transcribe.lock` | single-flight lock path (state dir, not /run: /run is wiped when the oneshot unit stops) |
| `FW_DEBUG` | `0` | extra logging |
| `FW_LISTEN` *(fw-web)* | `127.0.0.1:8973` | bind address `host:port` |
| `FW_SUDO` *(fw-web)* | `/run/wrappers/bin/sudo` | setuid sudo binary (NixOS). Override on non-NixOS. |
| `FW_SYSTEMCTL` *(fw-web)* | `/run/current-system/sw/bin/systemctl` | systemctl path. Override on non-NixOS. |

The web app's "Run transcription now" spawns
`sudo -n $FW_SYSTEMCTL start --no-block frigate-transcribe.service` — the
systemd unit name `frigate-transcribe.service` must match your deployment (or
change the code / provide a different trigger mechanism).

## State layout

`$FW_STATE_DIR` holds media + run status; snippets and processed-file tracking
live in PostgreSQL (table `snippets`, `processed`, `meta`):

```
models/       ggml whisper + silero VAD models (downloaded once)
work/         temporary wav files
www/clips/    playable clip mp4s          <- served at /media/clips/...
www/gifs/     animated thumbnail GIFs     <- served at /media/gifs/...
run.json      current / last run status (polled by the web UI)
```

`www/` is 0755 so a web server running as another user can serve it, or proxy
`/media/` through `fw-web` (which serves it with Range support).

## Data management (large datasets)

- Indexed PostgreSQL queries + `limit`/`offset` pagination handle large
  histories (the old JSON store is replaced entirely).
- Calendar filter: `from=`/`to=` (`YYYY-MM-DD`, UTC) narrow the list.
- ⭐ **Pinning**: a snippet can be tagged important (`pinned`) — pinned items
  are **never** touched by archive/delete, survive re-transcription upserts,
  and can be filtered with `pinned=1`.
- **Archive** (`POST /api/archive {older_than_days}`) hides old snippets from
  the default view (pinned protected).
- **Delete** (`POST /api/delete {older_than_days|ids}`) permanently removes
  snippets and their clips/GIFs (pinned protected).

## Web app

Routes served by `fw-web`:

| Route | Description |
|---|---|
| `GET /` | UI (embedded `assets/index.html`) |
| `GET /api/snippets?camera=&q=&from=&to=&pinned=&archived=&limit=&offset=` | snippet list, newest first (indexed + paginated) |
| `GET /api/status` | last/current run + counts (incl. pinned/archived) |
| `POST /api/run` | trigger a batch run (sudoers-gated) |
| `POST /api/snippets/{id}/pin` | toggle the ⭐ important tag |
| `POST /api/archive` | `{"older_than_days": N}` archive (pinned protected) |
| `POST /api/delete` | `{"older_than_days": N}` and/or `{"ids": [...]}` delete + media (pinned protected) |
| `GET /media/*` | clips + gifs (Range supported) |

## Enabling audio in Frigate

Frigate's default record setup records video only. The recordings must carry an
audio track for this tool to find anything. In your Frigate `config.yaml`:

```yaml
ffmpeg:
  output_args:
    record: preset-record-generic-audio-copy   # keeps audio in segments
go2rtc:
  streams:
    front_door_record:
      - "ffmpeg:front_door#video=h264#width=1280#height=720#bitrate=1000k#audio=aac#raw=-r 10"
```

(`#audio=aac` on each `*_record` restream; cameras whose RTSP source has no mic
will simply produce no audio — add `#audio=aac` only where a mic exists.)

Recordings created *before* audio was enabled are video-only and are skipped
(recorded as `no_audio` in `processed.json`); only new segments will produce
snippets.

## NixOS integration example

```nix
# Use as a flake input:
#   inputs.frigate-whisper.url = "path:/path/to/frigate-whisper";
#   ... specialArgs = { inherit frigate-whisper; };
{ pkgs, lib, frigate-whisper, ... }:
let
  fw = frigate-whisper.packages.${pkgs.system}.default;
  transcribeCmd = pkgs.writeShellScriptBin "fw-transcribe" ''
    export PATH=${lib.makeBinPath [ pkgs.ffmpeg-headless pkgs.whisper-cpp pkgs.coreutils pkgs.findutils ]}:$PATH
    exec ${fw}/bin/fw-transcribe "$@"
  '';
  webCmd = pkgs.writeShellScriptBin "fw-web" ''
    exec ${fw}/bin/fw-web "$@"
  '';
in {
  users.users.frigate-whisper = { uid = 8972; group = "users"; isNormalUser = true; };

  systemd.services.frigate-transcribe = {
    description = "VAD + whisper transcription of Frigate camera recordings";
    after = [ "network-online.target" ];
    wants = [ "network-online.target" ];
    serviceConfig = {
      Type = "oneshot";
      User = "frigate-whisper";
      Group = "users";
      ExecStart = "${transcribeCmd}/bin/fw-transcribe";
      RuntimeDirectory = "frigate-whisper";
      StateDirectory = "frigate-whisper";
      StateDirectoryMode = "0750";
      TimeoutStartSec = "0";        # long batch runs
      Restart = "on-failure";
      RestartSec = "2min";
    };
    environment = {
      FW_STATE_DIR = "/var/lib/frigate-whisper";
      FW_RECORDINGS_DIR = "/frigate-storage/recordings";   # your mount
      FW_CAMERAS = "front_door back_yard";                 # your cameras
      FW_DATABASE_URL = "postgres://frigate_whisper:PASSWORD@127.0.0.1:5432/frigate_whisper?sslmode=disable";
      FW_MODEL = "ggml-small.en.bin";
      FW_THREADS = "10";
      FW_MAX_FILES = "90";
      FW_MAX_RUN_SECONDS = "1500";
    };
  };

  systemd.timers.frigate-transcribe = {
    wantedBy = [ "timers.target" ];
    timerConfig = {
      Unit = "frigate-transcribe.service";
      OnCalendar = "*:0/30";
      Persistent = true;
      RandomizedDelaySec = "3min";
    };
  };

  systemd.services.frigate-whisper-web = {
    wantedBy = [ "multi-user.target" ];
    serviceConfig = {
      User = "frigate-whisper";
      Group = "users";
      ExecStart = "${webCmd}/bin/fw-web";
      Restart = "always";
      RestartSec = "5s";
    };
    environment = {
      FW_STATE_DIR = "/var/lib/frigate-whisper";
      FW_LISTEN = "127.0.0.1:8973";
      FW_CAMERAS = "front_door back_yard";
      FW_DATABASE_URL = "postgres://frigate_whisper:PASSWORD@127.0.0.1:5432/frigate_whisper?sslmode=disable";
    };
  };

  # optional: nginx vhost, proxy /media/ through the app
  services.nginx.virtualHosts."whisper.example.com" = {
    forceSSL = true;
    basicAuthFile = "/path/to/htpasswd";
    locations."/" = { proxyPass = "http://127.0.0.1:8973"; };
    locations."/media/" = { proxyPass = "http://127.0.0.1:8973"; };
  };

  # the web UI's "Run transcription now" button (exact-arg match required)
  security.sudo.extraRules = [{
    users = [ "frigate-whisper" ];
    commands = [
      { command = "/run/current-system/sw/bin/systemctl start --no-block frigate-transcribe.service"; options = [ "NOPASSWD" ]; }
      { command = "/run/current-system/sw/bin/systemctl start frigate-transcribe.service"; options = [ "NOPASSWD" ]; }
      { command = "/run/current-system/sw/bin/systemctl stop frigate-transcribe.service"; options = [ "NOPASSWD" ]; }
    ];
  }];
}
```

Notes for integrators:

- Create the database once: `CREATE USER frigate_whisper; CREATE DATABASE
  frigate_whisper OWNER frigate_whisper;` (on NixOS you can add the db/user to
  `services.postgresql.ensureDatabases`/`ensureUsers` instead).
- The state dir is `0750` owned by the service user — nginx's worker cannot
  traverse it, so **proxy `/media/` through `fw-web`** rather than using an
  nginx `alias` (or chmod the dirs / add the web user to the owning group).
- A **one-off backlog scan** (e.g. after enabling audio, or to clear a large
  history): run `fw-transcribe` with `FW_MAX_FILES` and `FW_MAX_RUN_SECONDS`
  raised — Postgres per-file writes are cheap, so no extra batching is needed.
- SIGTERM/SIGINT are handled: `run.json` is never left stuck at
  `running=true` (a watchdog force-cleans it after a grace period if a
  subprocess is hung).

## License

MIT
