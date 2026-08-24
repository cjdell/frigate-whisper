//! PostgreSQL storage for snippets + processed-file tracking.
//!
//! All values are passed as `&str` parameters and cast in SQL, so the same
//! queries work with both the sync `postgres` crate (fw-transcribe) and the
//! async `tokio-postgres` one (fw-web).

use std::path::Path;

use serde::Serialize;
use serde_json::Value;

pub const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS snippets (
    id            TEXT PRIMARY KEY,
    camera        TEXT NOT NULL,
    datetime      TEXT NOT NULL,          -- canonical UTC ISO, lexicographically sortable
    datetime_local TEXT,
    start_sec     DOUBLE PRECISION,
    end_sec       DOUBLE PRECISION,
    duration      DOUBLE PRECISION,
    text          TEXT NOT NULL DEFAULT '',
    clip          TEXT,
    gif           TEXT,
    source        TEXT,
    processed_at  TEXT,
    clip_ok       BOOLEAN NOT NULL DEFAULT FALSE,
    gif_ok        BOOLEAN NOT NULL DEFAULT FALSE,
    pinned        BOOLEAN NOT NULL DEFAULT FALSE,   -- important: never archived/deleted
    archived      BOOLEAN NOT NULL DEFAULT FALSE    -- hidden from the default view
);
CREATE INDEX IF NOT EXISTS idx_snippets_datetime ON snippets (datetime);
CREATE INDEX IF NOT EXISTS idx_snippets_camera   ON snippets (camera);
CREATE INDEX IF NOT EXISTS idx_snippets_pinned   ON snippets (pinned);
CREATE INDEX IF NOT EXISTS idx_snippets_archived ON snippets (archived);

CREATE TABLE IF NOT EXISTS processed (
    path         TEXT PRIMARY KEY,
    mtime        DOUBLE PRECISION,
    size         BIGINT,
    status       TEXT,
    snippets     BIGINT NOT NULL DEFAULT 0,
    error        TEXT,
    processed_at TEXT
);

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT
);
";

/// Upsert a snippet, preserving `pinned`/`archived` on reprocess so an
/// important tag is never lost when the same recording is re-transcribed.
pub const UPSERT_SNIPPET_SQL: &str = "
INSERT INTO snippets
  (id, camera, datetime, datetime_local, start_sec, end_sec, duration,
   text, clip, gif, source, processed_at, clip_ok, gif_ok, pinned, archived)
VALUES ($1::text, $2::text, $3::text, $4::text, $5::double precision, $6::double precision,
        $7::double precision, $8::text, $9::text, $10::text, $11::text, $12::text,
        $13::boolean, $14::boolean, FALSE, FALSE)
ON CONFLICT (id) DO UPDATE SET
  camera = EXCLUDED.camera, datetime = EXCLUDED.datetime,
  datetime_local = EXCLUDED.datetime_local,
  start_sec = EXCLUDED.start_sec, end_sec = EXCLUDED.end_sec,
  duration = EXCLUDED.duration, text = EXCLUDED.text,
  clip = EXCLUDED.clip, gif = EXCLUDED.gif, source = EXCLUDED.source,
  processed_at = EXCLUDED.processed_at,
  clip_ok = EXCLUDED.clip_ok, gif_ok = EXCLUDED.gif_ok,
  pinned = snippets.pinned, archived = snippets.archived
";

pub const UPSERT_PROCESSED_SQL: &str = "
INSERT INTO processed (path, mtime, size, status, snippets, error, processed_at)
VALUES ($1::text, $2::double precision, $3::bigint, $4::text, $5::bigint, $6::text, $7::text)
ON CONFLICT (path) DO UPDATE SET
  mtime = EXCLUDED.mtime, size = EXCLUDED.size, status = EXCLUDED.status,
  snippets = EXCLUDED.snippets, error = EXCLUDED.error,
  processed_at = EXCLUDED.processed_at
";

#[derive(Debug, Clone, Serialize)]
pub struct Snippet {
    pub id: String,
    pub camera: String,
    pub datetime: String,
    pub datetime_local: String,
    pub start: f64,
    pub end: f64,
    pub duration: f64,
    pub text: String,
    pub clip: String,
    pub gif: String,
    pub source: String,
    pub processed_at: String,
    pub clip_ok: bool,
    pub gif_ok: bool,
    pub pinned: bool,
    pub archived: bool,
}

#[derive(Debug, Default, Clone)]
pub struct SnippetFilters {
    pub camera: Option<String>,
    pub q: Option<String>,
    pub from: Option<String>, // YYYY-MM-DD (UTC)
    pub to: Option<String>,   // YYYY-MM-DD (UTC, inclusive)
    pub pinned: bool,         // only pinned
    pub archived: Option<bool>, // None = both, Some(false) = live only (default), Some(true) = archived only
    pub limit: usize,
    pub offset: usize,
}

/// Build `WHERE ... ORDER BY datetime DESC` (no LIMIT/OFFSET here).
/// Returns (sql_suffix, params in $1.. order).
/// A typed query parameter for the filter builder. tokio-postgres sends
/// params in binary format and rejects values whose Rust type doesn't match
/// the SQL cast (e.g. a `String` for `$1::boolean`), so we must keep the
/// right Rust type per clause.
pub enum PgParam {
    Text(String),
    Bool(bool),
}

pub fn where_sql(f: &SnippetFilters) -> (String, Vec<PgParam>) {
    let mut clauses: Vec<String> = Vec::new();
    let mut params: Vec<PgParam> = Vec::new();
    let mut n = 1usize;

    if let Some(cam) = &f.camera {
        if !cam.is_empty() {
            params.push(PgParam::Text(cam.clone()));
            clauses.push(format!("camera = ${n}::text"));
            n += 1;
        }
    }
    if let Some(q) = &f.q {
        if !q.is_empty() {
            params.push(PgParam::Text(format!("%{}%", q.to_lowercase())));
            clauses.push(format!("text ILIKE ${n}::text"));
            n += 1;
        }
    }
    if let Some(from) = &f.from {
        if !from.is_empty() {
            params.push(PgParam::Text(format!("{from}T00:00:00+00:00")));
            clauses.push(format!("datetime >= ${n}::text"));
            n += 1;
        }
    }
    if let Some(to) = &f.to {
        if !to.is_empty() {
            let next = next_day(to);
            params.push(PgParam::Text(format!("{next}T00:00:00+00:00")));
            clauses.push(format!("datetime < ${n}::text"));
            n += 1;
        }
    }
    if f.pinned {
        params.push(PgParam::Bool(true));
        clauses.push(format!("pinned = ${n}::boolean"));
        n += 1;
    }
    if let Some(arch) = f.archived {
        params.push(PgParam::Bool(arch));
        clauses.push(format!("archived = ${n}::boolean"));
        n += 1;
    }

    let sql = if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    };
    (sql, params)
}

/// YYYY-MM-DD -> next day (YYYY-MM-DD), used for inclusive `to` bounds.
pub fn next_day(ymd: &str) -> String {
    let y = ymd.get(0..4).and_then(|s| s.parse::<i64>().ok()).unwrap_or(1970);
    let m = ymd.get(5..7).and_then(|s| s.parse::<i64>().ok()).unwrap_or(1);
    let d = ymd.get(8..10).and_then(|s| s.parse::<i64>().ok()).unwrap_or(1);
    let days = crate::days_from_civil(y, m, d) + 1;
    let (ny, nm, nd) = civil_from_days(days);
    format!("{ny:04}-{nm:02}-{nd:02}")
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}

/// Normalize an ISO datetime string to the canonical sortable form
/// (drops fractional seconds; parses UTC).
pub fn normalize_dt(s: &str) -> String {
    crate::format_utc(crate::parse_utc_epoch(s).unwrap_or(0))
}

/// One-time / catch-up import of legacy `snippets.json` + `processed.json`
/// into Postgres. `upsert_snippet`/`upsert_processed` are the per-client
/// executors; `get_meta`/`set_meta` track the imported file mtimes so we only
/// re-import when the JSON changed (e.g. a legacy run finished afterwards).
pub fn migrate_json<F, G, M, N>(
    state_dir: &Path,
    mut upsert_snippet: F,
    mut upsert_processed: G,
    mut get_meta: M,
    mut set_meta: N,
) -> Result<(), String>
where
    F: FnMut(&Snippet) -> Result<(), String>,
    G: FnMut(&str, f64, i64, &str, i64, Option<&str>, &str) -> Result<(), String>,
    M: FnMut(&str) -> Result<Option<String>, String>,
    N: FnMut(&str, &str) -> Result<(), String>,
{
    // ---- snippets.json ----
    let jp = state_dir.join("snippets.json");
    if let Ok(md) = std::fs::metadata(&jp) {
        let mtime = crate::mtime_secs(&md.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH));
        let key = "json_snippets_mtime";
        let imported = get_meta(key)?.and_then(|v| v.parse::<f64>().ok()).unwrap_or(-1.0);
        if mtime > imported {
            if let Ok(text) = std::fs::read_to_string(&jp) {
                if let Ok(v) = serde_json::from_str::<Value>(&text) {
                    if let Some(map) = v.get("snippets").and_then(|v| v.as_object()) {
                        let mut n = 0usize;
                        for (id, s) in map {
                            let sn = snippet_from_json(id, s);
                            upsert_snippet(&sn)?;
                            n += 1;
                        }
                        crate::log(&format!("db migration: imported {n} snippets from snippets.json"));
                    }
                }
            }
            set_meta(key, &mtime.to_string())?;
        }
    }

    // ---- processed.json ----
    let pp = state_dir.join("processed.json");
    if let Ok(md) = std::fs::metadata(&pp) {
        let mtime = crate::mtime_secs(&md.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH));
        let key = "json_processed_mtime";
        let imported = get_meta(key)?.and_then(|v| v.parse::<f64>().ok()).unwrap_or(-1.0);
        if mtime > imported {
            if let Ok(text) = std::fs::read_to_string(&pp) {
                if let Ok(v) = serde_json::from_str::<Value>(&text) {
                    if let Some(map) = v.as_object() {
                        let mut n = 0usize;
                        for (path, p) in map {
                            upsert_processed(
                                path,
                                p.get("mtime").and_then(|x| x.as_f64()).unwrap_or(0.0),
                                p.get("size").and_then(|x| x.as_u64()).unwrap_or(0) as i64,
                                p.get("status").and_then(|x| x.as_str()).unwrap_or("ok"),
                                p.get("snippets").and_then(|x| x.as_u64()).unwrap_or(0) as i64,
                                p.get("error").and_then(|x| x.as_str()),
                                p.get("processed_at").and_then(|x| x.as_str()).unwrap_or(""),
                            )?;
                            n += 1;
                        }
                        crate::log(&format!("db migration: imported {n} processed records from processed.json"));
                    }
                }
            }
            set_meta(key, &mtime.to_string())?;
        }
    }
    Ok(())
}

fn snippet_from_json(id: &str, s: &Value) -> Snippet {
    let f = |k: &str, def: f64| s.get(k).and_then(|v| v.as_f64()).unwrap_or(def);
    let st = |k: &str, def: &str| s.get(k).and_then(|v| v.as_str()).unwrap_or(def).to_string();
    let b = |k: &str| s.get(k).and_then(|v| v.as_bool()).unwrap_or(false);
    let raw_dt = st("datetime", "");
    let dt = normalize_dt(&raw_dt);
    Snippet {
        id: id.to_string(),
        camera: st("camera", ""),
        datetime: dt.clone(),
        datetime_local: normalize_dt(&st("datetime_local", &dt)),
        start: f("start", 0.0),
        end: f("end", 0.0),
        duration: f("duration", 0.0),
        text: st("text", ""),
        clip: st("clip", ""),
        gif: st("gif", ""),
        source: st("source", ""),
        processed_at: st("processed_at", ""),
        clip_ok: b("clip_ok"),
        gif_ok: b("gif_ok"),
        pinned: b("pinned"),
        archived: b("archived"),
    }
}
