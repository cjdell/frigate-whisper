//! Shared helpers for the frigate-whisper binaries (batch transcription and
//! web UI). All state lives under `FW_STATE_DIR` (/var/lib/frigate-whisper):
//!
//!   models/       ggml whisper + silero VAD models (downloaded once if missing)
//!   work/         temporary wav files
//!   www/clips/    playable clip mp4s          (nginx serves /media/clips/...)
//!   www/gifs/     animated thumbnail GIFs     (nginx serves /media/gifs/...)
//!   snippets.json snippet records (upserted by id)
//!   processed.json source file -> {mtime, size, status, ...}
//!   run.json      current / last run status (polled by the web UI)

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;

pub mod db;

// --------------------------------------------------------------- config ----
pub struct Config {
    pub state_dir: PathBuf,
    pub recordings_dir: PathBuf,
    pub cameras: Vec<String>,
    pub model_name: String,
    pub whisper_model_url: String,
    pub vad_model_name: String,
    pub vad_model_url: String,
    pub threads: usize,
    pub max_files: usize,
    pub max_run_seconds: u64,
    pub fresh_age: f64,          // skip files younger than this (in-progress segment)
    pub clip_pad: f64,           // context around speech (s)
    pub merge_gap: f64,          // merge speech segments closer than this (s)
    pub min_snippet: f64,        // drop tiny snippets (s)
    pub gif_max_seconds: f64,    // cap GIF length (s)
    pub reprocess: bool,         // ignore processed.json
    pub write_every: usize,      // batch state (snippets/processed) writes every N files
    pub lock_path: PathBuf,
    pub debug: bool,
}

fn env_str(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn env_f64(key: &str, default: f64) -> f64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

impl Config {
    pub fn from_env() -> Config {
        let state_dir = PathBuf::from(env_str("FW_STATE_DIR", "/var/lib/frigate-whisper"));
        let model_name = env_str("FW_MODEL", "ggml-small.en.bin");
        let vad_model_name = "ggml-silero-v6.2.0.bin".to_string();
        // Lock lives in the state dir, NOT /run: /run/frigate-whisper is the
        // oneshot unit's RuntimeDirectory and is deleted whenever the unit
        // stops (the flock then survives on the unlinked inode, but the path
        // is gone - the web app can no longer probe it). A stable path lets
        // fw-web decide "is a run really active?" via a non-blocking flock
        // instead of guessing from timestamps.
        let lock_path = match env_str("FW_LOCK", "") {
            s if s.is_empty() => state_dir.join("transcribe.lock"),
            s => PathBuf::from(s),
        };
        Config {
            state_dir,
            // Frigate's standard container media dir; override with
            // FW_RECORDINGS_DIR if your recordings live elsewhere.
            recordings_dir: PathBuf::from(env_str("FW_RECORDINGS_DIR", "/media/frigate/recordings")),
            // no default cameras: a deploy must set FW_CAMERAS explicitly
            cameras: env_str("FW_CAMERAS", "")
                .split_whitespace()
                .map(|s| s.to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            whisper_model_url: format!(
                "https://huggingface.co/ggerganov/whisper.cpp/resolve/main/{model_name}"
            ),
            model_name,
            vad_model_name: vad_model_name.clone(),
            vad_model_url: format!(
                "https://huggingface.co/ggml-org/whisper-vad/resolve/main/{vad_model_name}"
            ),
            threads: env_usize("FW_THREADS", 10),
            max_files: env_usize("FW_MAX_FILES", 90),
            max_run_seconds: env_usize("FW_MAX_RUN_SECONDS", 1500) as u64,
            fresh_age: env_f64("FW_FRESH_AGE", 65.0),
            clip_pad: env_f64("FW_CLIP_PAD", 0.35),
            merge_gap: env_f64("FW_MERGE_GAP", 1.2),
            min_snippet: env_f64("FW_MIN_SNIPPET", 0.4),
            gif_max_seconds: env_f64("FW_GIF_MAX", 4.0),
            reprocess: env_str("FW_REPROCESS", "0") == "1",
            write_every: env_usize("FW_WRITE_EVERY", 1),
            lock_path,
            debug: env_str("FW_DEBUG", "0") == "1",
        }
    }

    pub fn model_path(&self) -> PathBuf {
        self.state_dir.join("models").join(&self.model_name)
    }

    pub fn vad_model_path(&self) -> PathBuf {
        self.state_dir.join("models").join(&self.vad_model_name)
    }
}

// --------------------------------------------------------------- helpers ----
pub fn now_iso() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format_utc(secs as i64)
}

pub fn now_epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Format a Unix epoch as `YYYY-MM-DDTHH:MM:SS+00:00` (UTC), using the
/// Howard Hinnant civil-from-days algorithm (no chrono dependency).
pub fn format_utc(epoch_secs: i64) -> String {
    let days = epoch_secs.div_euclid(86_400);
    let rem = epoch_secs.rem_euclid(86_400);
    let (hh, mm, ss) = (rem / 3600, (rem % 3600) / 60, rem % 60);

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let y = if m <= 2 { y + 1 } else { y };

    format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}+00:00")
}

/// Inverse of `format_utc`'s civil conversion: (y, m, d) -> days since epoch.
pub fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

pub fn log(msg: &str) {
    println!("[{}] {}", now_iso(), msg);
    let _ = std::io::Write::flush(&mut std::io::stdout());
}

/// Run a command, capturing stdout/stderr, with a timeout (kill on expiry).
pub fn run_cmd(cmd: &[&str], timeout: Duration) -> Result<(i32, String, String), String> {
    if cmd.is_empty() {
        return Err("empty command".into());
    }
    let mut child = Command::new(cmd[0])
        .args(&cmd[1..])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn {}: {e}", cmd[0]))?;
    let output = match child.wait_with_output_timeout(timeout) {
        Ok(o) => o,
        Err(e) => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!("timeout after {}s: {e}", timeout.as_secs()));
        }
    };
    Ok((
        output.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    ))
}

trait WaitWithOutputTimeout {
    fn wait_with_output_timeout(&mut self, timeout: Duration)
        -> std::io::Result<std::process::Output>;
}

impl WaitWithOutputTimeout for std::process::Child {
    fn wait_with_output_timeout(
        &mut self,
        timeout: Duration,
    ) -> std::io::Result<std::process::Output> {
        use std::io::Read;
        use std::thread;

        let mut stdout = self.stdout.take().expect("stdout piped");
        let mut stderr = self.stderr.take().expect("stderr piped");
        let mut out_buf = Vec::new();
        let mut err_buf = Vec::new();

        let deadline = std::time::Instant::now() + timeout;
        loop {
            match self.try_wait() {
                Ok(Some(status)) => {
                    let _ = stdout.read_to_end(&mut out_buf);
                    let _ = stderr.read_to_end(&mut err_buf);
                    return Ok(std::process::Output {
                        status,
                        stdout: out_buf,
                        stderr: err_buf,
                    });
                }
                Ok(None) => {
                    if std::time::Instant::now() >= deadline {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            format!("command timed out after {}s", timeout.as_secs()),
                        ));
                    }
                    thread::sleep(Duration::from_millis(50));
                }
                Err(e) => return Err(e),
            }
        }
    }
}

pub fn read_json(path: &Path) -> Value {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or(Value::Null)
}

pub fn write_json_atomic(path: &Path, v: &Value) -> std::io::Result<()> {
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(v).unwrap_or_default())?;
    std::fs::rename(&tmp, path)?;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644));
    Ok(())
}

pub fn ensure_layout(cfg: &Config) -> std::io::Result<()> {
    for (dir, mode) in [
        (cfg.state_dir.join("models"), 0o700),
        (cfg.state_dir.join("work"), 0o700),
        (cfg.state_dir.join("www").join("clips"), 0o755),
        (cfg.state_dir.join("www").join("gifs"), 0o755),
    ] {
        std::fs::create_dir_all(&dir)?;
        let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode));
    }
    Ok(())
}

/// Download `url` to `dest` (tmp + atomic rename), skipping if already present.
pub fn download(url: &str, dest: &Path) -> Result<(), String> {
    if dest.exists() && dest.metadata().map(|m| m.len() > 0).unwrap_or(false) {
        return Ok(());
    }
    if let Some(parent) = dest.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    log(&format!("downloading {url} -> {}", dest.display()));
    let tmp = dest.with_extension("bin.part");
    let resp = ureq::get(url)
        .timeout(Duration::from_secs(600))
        .call()
        .map_err(|e| format!("download {url}: {e}"))?;
    let mut body = Vec::new();
    use std::io::Read;
    let mut reader = resp.into_reader();
    reader
        .read_to_end(&mut body)
        .map_err(|e| format!("read {url}: {e}"))?;
    std::fs::write(&tmp, &body).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, dest).map_err(|e| format!("rename: {e}"))?;
    let _ = std::fs::set_permissions(dest, std::fs::Permissions::from_mode(0o644));
    log(&format!(
        "downloaded {} ({} bytes)",
        dest.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default(),
        body.len()
    ));
    Ok(())
}

pub fn ensure_models(cfg: &Config) -> Result<(), String> {
    download(&cfg.whisper_model_url, &cfg.model_path())?;
    download(&cfg.vad_model_url, &cfg.vad_model_path())?;
    Ok(())
}

/// Merge speech segments closer than `gap` seconds.
pub fn merge_segments(segs: &mut Vec<(f64, f64)>, gap: f64) {
    segs.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
    let mut merged: Vec<(f64, f64)> = Vec::with_capacity(segs.len());
    for &(s, e) in segs.iter() {
        if let Some(last) = merged.last_mut() {
            if s - last.1 < gap {
                if e > last.1 {
                    last.1 = e;
                }
                continue;
            }
        }
        merged.push((s, e));
    }
    *segs = merged;
}

pub fn mtime_secs(t: &SystemTime) -> f64 {
    t.duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0)
}

/// Parse a UTC ISO datetime ("YYYY-MM-DDTHH:MM:SS[.fff](+00:00|Z)") to epoch
/// seconds. Returns 0 on garbage.
pub fn parse_utc_epoch(iso: &str) -> Option<i64> {
    let iso = iso.strip_suffix('Z').unwrap_or(iso);
    let iso = iso.strip_suffix("+00:00").unwrap_or(iso);
    let (date, time) = iso.split_once('T')?;
    let y = date.get(0..4)?.parse::<i64>().ok()?;
    let mo = date.get(5..7)?.parse::<i64>().ok()?;
    let d = date.get(8..10)?.parse::<i64>().ok()?;
    let h = time.get(0..2)?.parse::<i64>().ok()?;
    let mi = time.get(3..5)?.parse::<i64>().ok()?;
    let se = time.get(6..8)?.parse::<i64>().ok()?;
    let days = days_from_civil(y, mo, d);
    Some(days * 86_400 + h * 3600 + mi * 60 + se)
}
