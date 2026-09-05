//! fw-transcribe: batch VAD + transcription of Frigate outdoor camera audio.
//!
//! For every unprocessed recording segment (10 s mp4, one per camera per 10 s)
//! of the configured cameras:
//!
//!   1. ffprobe - verify the segment has an audio track (recordings made
//!                before audio was enabled are video-only and are skipped)
//!   2. ffmpeg  - extract a mono 16 kHz WAV
//!   3. whisper-vad-speech-segments (silero VAD) - locate speech segments
//!   4. merge speech segments that are close together, pad with a small margin
//!   5. per speech segment:
//!      - ffmpeg: clip mp4 (video + audio) for playback in the web UI
//!      - ffmpeg: animated GIF thumbnail generated from the clip frames
//!      - whisper-cli: transcribe the segment (best effort)
//!   6. upsert snippet records into Postgres and mark the file as processed
//!
//! Compute is CPU-only (whisper.cpp, threads configurable) - nothing leaves
//! this server. Run as a systemd oneshot (timer + manual "force run" from the
//! web UI).
//!
//! Config via FW_* env vars (see lib.rs Config::from_env); requires
//! FW_DATABASE_URL (PostgreSQL).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::exit;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use fs2::FileExt;
use regex::Regex;
use serde_json::{json, Value};

use frigate_whisper::db::{self, Snippet};
use frigate_whisper::{
    ensure_layout, ensure_models, format_utc, log, merge_segments, mtime_secs, now_iso,
    read_json, run_cmd, write_json_atomic, Config,
};

fn main() {
    let cfg = Config::from_env();
    exit(run(&cfg));
}

fn run(cfg: &Config) -> i32 {
    if cfg.cameras.is_empty() {
        log("FATAL: no cameras configured (set FW_CAMERAS, e.g. 'front_door back_yard')");
        return 1;
    }
    let db_url = match std::env::var("FW_DATABASE_URL") {
        Ok(u) => u,
        Err(_) => {
            log("FATAL: FW_DATABASE_URL not set (postgres://user:pass@host:port/db)");
            return 1;
        }
    };
    if let Err(e) = ensure_layout(cfg) {
        log(&format!("FATAL ensure_layout: {e}"));
        return 1;
    }
    if let Err(e) = ensure_models(cfg) {
        log(&format!("FATAL ensure_models: {e}"));
        return 1;
    }

    // ---- Postgres ----
    let mut client = match postgres::Client::connect(&db_url, postgres::NoTls) {
        Ok(c) => c,
        Err(e) => {
            log(&format!("FATAL connect Postgres: {e}"));
            return 1;
        }
    };
    if let Err(e) = client.batch_execute(db::SCHEMA_SQL) {
        log(&format!("FATAL schema: {e}"));
        return 1;
    }
    if let Err(e) = migrate(&mut client, cfg) {
        log(&format!("FATAL migration: {e}"));
        return 1;
    }
    let total_before = snippet_count(&mut client);

    let run_path = cfg.state_dir.join("run.json");

    // single-flight lock
    if let Some(parent) = cfg.lock_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let lock_file = match std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&cfg.lock_path)
    {
        Ok(f) => f,
        Err(e) => {
            log(&format!("FATAL open lock {}: {e}", cfg.lock_path.display()));
            return 1;
        }
    };
    if let Err(e) = lock_file.try_lock_exclusive() {
        log(&format!("another transcription run is already active - exiting ({e})"));
        return 0;
    }
    // We now hold the exclusive lock, so no other transcribe process is alive.
    // If run.json still says running=true it was left by a hard-killed run
    // (SIGKILL, power loss) - mark it interrupted so a stale "transcribing…"
    // never survives until the next run starts.
    if let Some(mut v) = std::fs::read_to_string(&run_path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
    {
        if v.get("running").and_then(|x| x.as_bool()).unwrap_or(false) {
            log("previous run left run.json at running=true - marking it interrupted");
            v["running"] = json!(false);
            v["message"] = json!("interrupted (previous run)");
            if !v["finished"].is_string() {
                v["finished"] = json!(now_iso());
            }
            let _ = write_json_atomic(&run_path, &v);
        }
    }

    // Bounded scratch: purge wav files stranded in work/ by earlier crashed or
    // disk-full runs. The single-flight lock guarantees no other transcribe is
    // writing here, so anything older than a few minutes is stale. Without this
    // work/ grew ~5 GB/day until it filled the disk and took the whole service
    // down for ~40 h (Sep 2026).
    {
      let work_dir = cfg.state_dir.join("work");
      if let Ok(rd) = std::fs::read_dir(&work_dir) {
        let now = std::time::SystemTime::now();
        for e in rd.flatten() {
          if let Ok(md) = e.metadata() {
            if md.is_file() {
              let age = now
                .duration_since(md.modified().unwrap_or(SystemTime::UNIX_EPOCH))
                .map(|d| d.as_secs_f64())
                .unwrap_or(f64::INFINITY);
              if age > 300.0 {
                let _ = std::fs::remove_file(e.path());
              }
            }
          }
        }
      }
    }

    // ---- signals: never leave run.json stuck at running=true ----
    let term = Arc::new(AtomicBool::new(false));
    let _ = signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(&term));
    let _ = signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&term));
    {
        let term = Arc::clone(&term);
        let run_path = run_path.clone();
        std::thread::spawn(move || {
            while !term.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(200));
            }
            // grace period: let the main loop notice and finish its current
            // write; if it is stuck in a long subprocess, force-exit with a
            // clean run.json so the web UI never shows a stuck "transcribing…"
            std::thread::sleep(Duration::from_secs(30));
            if let Some(mut v) = std::fs::read_to_string(&run_path)
                .ok()
                .and_then(|s| serde_json::from_str::<Value>(&s).ok())
            {
                v["running"] = json!(false);
                v["message"] = json!("interrupted (killed)");
                v["finished"] = json!(now_iso());
                let _ = write_json_atomic(&run_path, &v);
            }
            exit(143);
        });
    }

    let started = now_iso();
    let t0 = Instant::now();
    let mut stats = RunStats::default();

    let processed = load_processed(&mut client);
    let candidates = list_candidates(cfg, &processed);
    stats.files_scanned = candidates.len();
    log(&format!("{} candidate segment(s)", candidates.len()));

    let running = json!({
        "running": true, "started": started, "finished": Value::Null,
        "model": cfg.model_name, "cameras": cfg.cameras,
        "files_scanned": candidates.len(), "files_processed": 0,
        "files_with_audio": 0, "files_with_speech": 0,
        "snippets_added": 0, "snippets_total": total_before,
        "errors": 0, "message": "running",
    });
    if let Err(e) = write_json_atomic(&run_path, &running) {
        log(&format!("FATAL write run.json: {e}"));
        return 1;
    }
    log(&format!(
        "frigate-whisper transcribe started (model={}, cameras={:?}, threads={}, max_files={})",
        cfg.model_name, cfg.cameras, cfg.threads, cfg.max_files
    ));

    let mut interrupted = false;
    let mut done = 0usize;
    let mut since_write = cfg.write_every; // write progress after the first file
    for (path, mtime, size) in &candidates {
        if term.load(Ordering::Relaxed) {
            interrupted = true;
            log("SIGTERM/SIGINT received - stopping");
            break;
        }
        if t0.elapsed().as_secs() > cfg.max_run_seconds {
            log("run time budget reached - stopping");
            break;
        }
        if let Err(e) = process_file(cfg, &mut client, path, *mtime, *size, &mut stats) {
            stats.errors += 1;
            log(&format!("ERROR processing {}: {e}", path.display()));
            let key = path.to_string_lossy();
            let _ = client.execute(
                db::UPSERT_PROCESSED_SQL,
                &[&key.as_ref(), &mtime_secs(mtime), &(*size as i64), &"error", &0i64, &e.chars().take(300).collect::<String>(), &now_iso()],
            );
        }
        // Scratch wavs are only needed while one segment is being processed;
        // remove them straight away (success AND error paths) so work/ stays
        // bounded instead of accumulating ~5 GB/day. Anything stranded by a
        // crash is purged at the start of the next run above.
        let _ = std::fs::remove_file(segment_wav_path(cfg, path));
        done += 1;
        since_write += 1;
        if since_write >= cfg.write_every {
            since_write = 0;
            // live progress so the web UI shows a moving counter instead of a
            // static "transcribing…" for the whole (possibly hours-long) run
            write_run_progress(
                &run_path, &started, cfg, &stats, done, candidates.len(),
                snippet_count(&mut client),
            );
        }
        if done % 500 == 0 {
            log(&format!(
                "progress: {done}/{} processed, audio={}, speech={}, snippets={}, errors={}",
                candidates.len(),
                stats.files_with_audio,
                stats.files_with_speech,
                stats.snippets_added,
                stats.errors
            ));
        }
    }

    // final state
    let message = if interrupted {
        "interrupted"
    } else if stats.errors == 0 {
        "ok"
    } else {
        &format!("{} error(s)", stats.errors)
    };
    let final_state = json!({
        "running": false, "started": started, "finished": now_iso(),
        "duration_sec": t0.elapsed().as_secs(),
        "model": cfg.model_name, "cameras": cfg.cameras,
        "files_scanned": stats.files_scanned,
        "files_with_audio": stats.files_with_audio,
        "files_with_speech": stats.files_with_speech,
        "snippets_added": stats.snippets_added,
        "errors": stats.errors,
        "snippets_total": snippet_count(&mut client),
        "message": message,
    });
    let _ = write_json_atomic(&run_path, &final_state);

    log(&format!(
        "done in {}s: scanned={} audio={} speech={} snippets={} errors={}",
        t0.elapsed().as_secs(),
        stats.files_scanned,
        stats.files_with_audio,
        stats.files_with_speech,
        stats.snippets_added,
        stats.errors
    ));
    if interrupted {
        143
    } else if stats.errors == 0 {
        0
    } else {
        1
    }
}

#[derive(Default)]
struct RunStats {
    files_scanned: usize,
    files_with_audio: usize,
    files_with_speech: usize,
    snippets_added: usize,
    errors: usize,
}

/// Rewrite run.json with live progress. Keeps the same field names as the
/// initial/final states (plus `files_processed` = files handled so far), so
/// the web UI can show a moving counter while a long run is in progress.
fn write_run_progress(
    run_path: &Path,
    started: &str,
    cfg: &Config,
    stats: &RunStats,
    done: usize,
    total: usize,
    snippets_total: usize,
) {
    let v = json!({
        "running": true, "started": started, "finished": Value::Null,
        "model": cfg.model_name, "cameras": cfg.cameras,
        "files_scanned": total, "files_processed": done,
        "files_with_audio": stats.files_with_audio,
        "files_with_speech": stats.files_with_speech,
        "snippets_added": stats.snippets_added,
        "snippets_total": snippets_total,
        "errors": stats.errors,
        "message": format!("running ({done}/{total} files)"),
    });
    let _ = write_json_atomic(run_path, &v);
}

// --------------------------------------------------------------- Postgres --
fn migrate(client: &mut postgres::Client, cfg: &Config) -> Result<(), String> {
    // One transaction around the whole import: 20k+ row upserts otherwise
    // cost 20k round trips (~1 min) instead of a couple of seconds.
    let mut tx = client.transaction().map_err(|e| e.to_string())?;
    let res = {
        // RefCell lets the four closures share the transaction (they run sequentially)
        let c = std::cell::RefCell::new(&mut tx);
        db::migrate_json(
            &cfg.state_dir,
            |s: &Snippet| {
                c.borrow_mut()
                    .execute(
                        db::UPSERT_SNIPPET_SQL,
                        &[
                            &s.id, &s.camera, &s.datetime, &s.datetime_local,
                            &s.start, &s.end, &s.duration, &s.text, &s.clip, &s.gif,
                            &s.source, &s.processed_at, &s.clip_ok, &s.gif_ok,
                        ],
                    )
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            },
            |path, mtime, size, status, snips, error, at| {
                c.borrow_mut()
                    .execute(
                        db::UPSERT_PROCESSED_SQL,
                        &[&path, &mtime, &size, &status, &snips, &error.unwrap_or(""), &at],
                    )
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            },
            |k| {
                c.borrow_mut()
                    .query_opt("SELECT value FROM meta WHERE key = $1::text", &[&k])
                    .map(|r| r.and_then(|row| row.get::<_, Option<String>>(0)))
                    .map_err(|e| e.to_string())
            },
            |k, v| {
                c.borrow_mut()
                    .execute(
                        "INSERT INTO meta (key, value) VALUES ($1::text, $2::text)
                         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                        &[&k, &v],
                    )
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            },
        )
    };
    match res {
        Ok(()) => tx.commit().map_err(|e| e.to_string()),
        Err(e) => {
            let _ = tx.rollback();
            Err(e)
        }
    }
}

fn snippet_count(client: &mut postgres::Client) -> usize {
    client
        .query_one("SELECT count(*) FROM snippets", &[])
        .map(|r| r.get::<_, i64>(0) as usize)
        .unwrap_or(0)
}

type ProcessedMap = HashMap<String, (f64, i64)>;

fn load_processed(client: &mut postgres::Client) -> ProcessedMap {
    let mut m = ProcessedMap::new();
    // status='error' rows are NOT treated as done: an extraction failure (e.g.
    // the disk filling up mid-run) must be retried on a later run, otherwise
    // that recording is missed forever. They are re-upserted as 'ok' once they
    // succeed.
    if let Ok(rows) =
        client.query("SELECT path, mtime, size FROM processed WHERE status <> 'error'", &[])
    {
        for row in rows {
            if let Ok(path) = row.try_get::<_, String>(0) {
                m.insert(path, (row.get::<_, f64>(1), row.get::<_, i64>(2)));
            }
        }
    }
    m
}

fn upsert_snippet(client: &mut postgres::Client, s: &Snippet) -> Result<(), String> {
    client
        .execute(
            db::UPSERT_SNIPPET_SQL,
            &[
                &s.id, &s.camera, &s.datetime, &s.datetime_local,
                &s.start, &s.end, &s.duration, &s.text, &s.clip, &s.gif,
                &s.source, &s.processed_at, &s.clip_ok, &s.gif_ok,
            ],
        )
        .map(|_| ())
        .map_err(|e| e.to_string())
}

// ------------------------------------------------------------ candidate scan
/// Unprocessed recording segments (oldest first).
///
/// Oldest-first matters after an outage: if the tool was down (or the disk
/// full) for a while, the newest-first ordering used to consume only the most
/// recent 500 files every run and *never* reached back into the missed
/// backlog - leaving a permanent hole. Processing oldest-first drains any
/// backlog as capacity allows, so no recording is ever skipped.
fn list_candidates(cfg: &Config, processed: &ProcessedMap) -> Vec<(PathBuf, SystemTime, u64)> {
    let mut out: Vec<(PathBuf, SystemTime, u64)> = Vec::new();
    for cam in &cfg.cameras {
        let pattern = format!("{}/*/*/{cam}/*.mp4", cfg.recordings_dir.display());
        let entries = match glob::glob(&pattern) {
            Ok(e) => e,
            Err(e) => {
                log(&format!("glob pattern {pattern}: {e}"));
                continue;
            }
        };
        for entry in entries.flatten() {
            let meta = match entry.metadata() {
                Ok(m) => m,
                Err(_) => continue,
            };
            let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            let now = SystemTime::now();
            let age = now.duration_since(mtime).map(|d| d.as_secs_f64()).unwrap_or(0.0);
            if age < cfg.fresh_age {
                continue; // segment still being written
            }
            let key = entry.to_string_lossy().into_owned();
            if !cfg.reprocess {
                if let Some(&(pm, ps)) = processed.get(&key) {
                    if (pm - mtime_secs(&mtime)).abs() < 1e-3 && ps == meta.len() as i64 {
                        continue; // already handled this exact file
                    }
                }
            }
            out.push((entry, mtime, meta.len()));
        }
    }
    // path ascending == oldest recording first (zero-padded paths)
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out.truncate(cfg.max_files);
    out
}

/// State-dir scratch wav for a segment: work/{camera}_{date}_{hour}_{MM.SS}.wav.
fn segment_wav_path(cfg: &Config, path: &Path) -> PathBuf {
    cfg.state_dir.join("work").join(format!(
        "{}_{}_{}_{}.wav",
        path.parent()
            .and_then(|p| p.file_name())
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default(), // camera
        path.parent()
            .and_then(|p| p.parent())
            .and_then(|p| p.parent())
            .and_then(|p| p.file_name())
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default(), // date
        path.parent()
            .and_then(|p| p.parent())
            .and_then(|p| p.file_name())
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default(), // hour
        path.file_stem()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default(), // MM.SS
    ))
}

// ---------------------------------------------------------------- processing
/// Handle one segment file; upsert snippets for each speech segment found.
fn process_file(
    cfg: &Config,
    client: &mut postgres::Client,
    path: &Path,
    mtime: SystemTime,
    size: u64,
    stats: &mut RunStats,
) -> Result<(), String> {
    let base = path
        .parent()
        .and_then(|p| p.file_name())
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default(); // camera
    let date = path
        .parent()
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())
        .and_then(|p| p.file_name())
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let hour = path
        .parent()
        .and_then(|p| p.parent())
        .and_then(|p| p.file_name())
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let mmss = path
        .file_stem()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let key = path.to_string_lossy().into_owned();
    let mtime_f = mtime_secs(&mtime);

    log(&format!("== {date} {hour}:00 {base} {mmss}.mp4"));

    if !probe_has_audio(path) {
        log("   no audio track (pre-audio recording) - skipping");
        client
            .execute(
                db::UPSERT_PROCESSED_SQL,
                &[&key, &mtime_f, &(size as i64), &"no_audio", &0i64, &"", &now_iso()],
            )
            .map_err(|e| e.to_string())?;
        return Ok(());
    }
    stats.files_with_audio += 1;

    let wav = segment_wav_path(cfg, path);
    if !extract_wav(path, &wav) {
        return Err("audio extraction failed".into());
    }
    let duration = probe_duration(&wav);

    let mut segs = vad_segments(cfg, &wav);
    merge_segments(&mut segs, cfg.merge_gap);
    log(&format!("   VAD: {} speech segment(s) in {duration:.1}s audio", segs.len()));
    if segs.is_empty() {
        client
            .execute(
                db::UPSERT_PROCESSED_SQL,
                &[&key, &mtime_f, &(size as i64), &"ok", &0i64, &"", &now_iso()],
            )
            .map_err(|e| e.to_string())?;
        return Ok(());
    }
    stats.files_with_speech += 1;

    // segment start = start of the 10 s Frigate segment (filename is UTC %M.%S)
    let seg_epoch = parse_segment_epoch(&date, &hour, &mmss, mtime);

    let mut n_new = 0usize;
    for (i, &(s, e)) in segs.iter().enumerate() {
        let p = (s - cfg.clip_pad).max(0.0);
        let q = (e + cfg.clip_pad).min(duration);
        if q - p < cfg.min_snippet {
            log(&format!("   snippet {i}: {s:.1}-{e:.1}s too short, skipping"));
            continue;
        }
        let sid = format!("{date}_{hour}_{base}_{mmss}_{i:02}");
        let clip = cfg.state_dir.join("www").join("clips").join(format!("{sid}.mp4"));
        let gif = cfg.state_dir.join("www").join("gifs").join(format!("{sid}.gif"));

        let ok_clip = make_clip(path, p, q - p, &clip);
        let ok_gif = make_gif(path, p, q - p, &gif, cfg.gif_max_seconds);

        let seg_wav = cfg.state_dir.join("work").join(format!("seg_{sid}.wav"));
        let seg_rc = run_cmd(
            &[
                "ffmpeg", "-nostdin", "-v", "error",
                "-ss", &format!("{p:.3}"), "-t", &format!("{:.3}", q - p),
                "-i", wav.to_str().unwrap(),
                "-ac", "1", "-ar", "16000", "-c:a", "pcm_s16le", "-y",
                seg_wav.to_str().unwrap(),
            ],
            Duration::from_secs(120),
        );
        let text = match seg_rc {
            Ok((0, _, _)) => transcribe_segment(cfg, &seg_wav, &sid),
            _ => String::new(),
        };
        // per-snippet wav no longer needed once transcribed
        let _ = std::fs::remove_file(&seg_wav);

        let ts_utc = seg_epoch + (p as i64);
        let sn = Snippet {
            id: sid.clone(),
            camera: base.clone(),
            datetime: format_utc(ts_utc),
            datetime_local: format_utc(ts_utc),
            start: (p * 100.0).round() / 100.0,
            end: (q * 100.0).round() / 100.0,
            duration: ((q - p) * 100.0).round() / 100.0,
            text,
            clip: format!("/media/clips/{sid}.mp4"),
            gif: format!("/media/gifs/{sid}.gif"),
            source: path
                .strip_prefix(&cfg.recordings_dir)
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_else(|_| key.clone()),
            processed_at: now_iso(),
            clip_ok: ok_clip,
            gif_ok: ok_gif,
            pinned: false,
            archived: false,
        };
        let t = sn.text.clone();
        upsert_snippet(client, &sn)?;
        n_new += 1;
        log(&format!("   + snippet {sid} [{p:.1}s-{q:.1}s] text={t:?}"));
    }

    stats.snippets_added += n_new;
    client
        .execute(
            db::UPSERT_PROCESSED_SQL,
            &[&key, &mtime_f, &(size as i64), &"ok", &(n_new as i64), &"", &now_iso()],
        )
        .map_err(|e| e.to_string())?;
    Ok(())
}

fn parse_segment_epoch(date: &str, hour: &str, mmss: &str, mtime: SystemTime) -> i64 {
    // "2026-08-24", "10", "52.11" -> UTC epoch of 2026-08-24T10:52:11
    if let (Some(y), Some(mo), Some(d)) = (
        date.get(0..4).and_then(|s| s.parse::<i64>().ok()),
        date.get(5..7).and_then(|s| s.parse::<i64>().ok()),
        date.get(8..10).and_then(|s| s.parse::<i64>().ok()),
    ) {
        if let (Some(h), Some(mi), Some(se)) = (
            hour.parse::<i64>().ok(),
            mmss.split('.').nth(0).and_then(|s| s.parse::<i64>().ok()),
            mmss.split('.').nth(1).and_then(|s| s.parse::<i64>().ok()),
        ) {
            let days = frigate_whisper::days_from_civil(y, mo, d);
            return days * 86_400 + h * 3600 + mi * 60 + se;
        }
    }
    // fallback: mtime minus the ~10 s segment length
    mtime_secs(&mtime) as i64 - 10
}

fn probe_has_audio(path: &Path) -> bool {
    let rc = run_cmd(
        &[
            "ffprobe", "-v", "error", "-select_streams", "a",
            "-show_entries", "stream=codec_type", "-of", "csv=p=0",
            path.to_str().unwrap(),
        ],
        Duration::from_secs(60),
    );
    matches!(rc, Ok((0, out, _)) if !out.trim().is_empty())
}

fn probe_duration(path: &Path) -> f64 {
    let rc = run_cmd(
        &[
            "ffprobe", "-v", "error", "-show_entries", "format=duration",
            "-of", "default=nw=1:nk=1", path.to_str().unwrap(),
        ],
        Duration::from_secs(60),
    );
    match rc {
        Ok((0, out, _)) => out.trim().parse::<f64>().unwrap_or(10.0),
        _ => 10.0,
    }
}

fn extract_wav(src: &Path, out: &Path) -> bool {
    let rc = run_cmd(
        &[
            "ffmpeg", "-nostdin", "-v", "error", "-i", src.to_str().unwrap(),
            "-vn", "-ac", "1", "-ar", "16000", "-c:a", "pcm_s16le", "-y",
            out.to_str().unwrap(),
        ],
        Duration::from_secs(300),
    );
    match rc {
        Ok((0, _, _)) => true,
        Ok((_, _, err)) => {
            log(&format!("  ERROR extracting audio: {}", err.trim().chars().take(300).collect::<String>()));
            false
        }
        Err(e) => {
            log(&format!("  ERROR extracting audio: {e}"));
            false
        }
    }
}

fn vad_segments(cfg: &Config, wav: &Path) -> Vec<(f64, f64)> {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"Speech segment \d+: start = ([\d.]+), end = ([\d.]+)").unwrap()
    });
    let rc = run_cmd(
        &[
            "whisper-vad-speech-segments",
            "-vm", cfg.vad_model_path().to_str().unwrap(),
            "-f", wav.to_str().unwrap(),
        ],
        Duration::from_secs(600),
    );
    let mut segs = Vec::new();
    match rc {
        Ok((0, out, _)) => {
            for cap in re.captures_iter(&out) {
                let s: f64 = cap[1].parse().unwrap_or(0.0);
                let e: f64 = cap[2].parse().unwrap_or(0.0);
                segs.push((s / 100.0, e / 100.0)); // tool prints centiseconds
            }
        }
        Ok((rc2, _, err)) => {
            log(&format!("  WARN vad rc={rc2}: {}", err.trim().chars().take(300).collect::<String>()));
        }
        Err(e) => log(&format!("  WARN vad: {e}")),
    }
    if cfg.debug {
        log(&format!("  [debug] vad segments: {segs:?}"));
    }
    segs
}

fn make_clip(src: &Path, start: f64, dur: f64, out: &Path) -> bool {
    let rc = run_cmd(
        &[
            "ffmpeg", "-nostdin", "-v", "error",
            "-ss", &format!("{start:.3}"), "-i", src.to_str().unwrap(),
            "-t", &format!("{dur:.3}"),
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "26",
            "-c:a", "aac", "-b:a", "48k", "-ac", "1", "-ar", "16000",
            "-movflags", "+faststart", "-y", out.to_str().unwrap(),
        ],
        Duration::from_secs(120),
    );
    match rc {
        Ok((0, _, _)) => true,
        Ok((_, _, err)) => {
            log(&format!("  ERROR clip: {}", err.trim().chars().take(300).collect::<String>()));
            false
        }
        Err(e) => {
            log(&format!("  ERROR clip: {e}"));
            false
        }
    }
}

fn make_gif(src: &Path, start: f64, dur: f64, out: &Path, gif_max: f64) -> bool {
    let dur = dur.min(gif_max);
    let vf = "fps=3,scale=240:-2:flags=lanczos,split[s0][s1];[s0]palettegen=max_colors=64[p];[s1][p]paletteuse=dither=bayer";
    let rc = run_cmd(
        &[
            "ffmpeg", "-nostdin", "-v", "error",
            "-ss", &format!("{start:.3}"), "-i", src.to_str().unwrap(),
            "-t", &format!("{dur:.3}"), "-vf", vf, "-loop", "0",
            "-y", out.to_str().unwrap(),
        ],
        Duration::from_secs(120),
    );
    match rc {
        Ok((0, _, _)) => true,
        Ok((_, _, err)) => {
            log(&format!("  ERROR gif: {}", err.trim().chars().take(300).collect::<String>()));
            false
        }
        Err(e) => {
            log(&format!("  ERROR gif: {e}"));
            false
        }
    }
}

fn transcribe_segment(cfg: &Config, wav: &Path, sid: &str) -> String {
    let prefix = cfg.state_dir.join("work").join(format!("seg_{sid}"));
    let rc = run_cmd(
        &[
            "whisper-cli", "-m", cfg.model_path().to_str().unwrap(),
            "-f", wav.to_str().unwrap(),
            "-t", &cfg.threads.to_string(), "-l", "en", "-np",
            "-oj", "-of", prefix.to_str().unwrap(),
        ],
        Duration::from_secs(600),
    );
    let json_path = PathBuf::from(format!("{}.json", prefix.display()));
    match rc {
        Ok((0, _, _)) => {
            let j = read_json(&json_path);
            let mut parts: Vec<String> = Vec::new();
            if let Some(transcription) = j.get("transcription").and_then(|v| v.as_array()) {
                static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
                let re = RE.get_or_init(|| Regex::new(r"^\s*\[[^\]]*\]\s*$").unwrap());
                for seg in transcription {
                    if let Some(t) = seg.get("text").and_then(|v| v.as_str()) {
                        let t = t.trim();
                        if !t.is_empty() && !re.is_match(t) {
                            parts.push(t.to_string());
                        }
                    }
                }
            }
            parts.join(" ").trim().to_string()
        }
        Ok((rc2, _, err)) => {
            if !err.to_lowercase().contains("no speech") {
                log(&format!("  WARN whisper rc={rc2}: {}", err.trim().chars().take(300).collect::<String>()));
            }
            String::new()
        }
        Err(e) => {
            log(&format!("  WARN whisper: {e}"));
            String::new()
        }
    }
}
