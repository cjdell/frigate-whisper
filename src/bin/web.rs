//! fw-web: frigate-whisper web UI (snippet browser + force-run button).
//!
//!   GET  /                       index page (embedded asset)
//!   GET  /api/snippets           ?camera=&q=&from=&to=&pinned=&archived=&limit=&offset=
//!   GET  /api/status             run.json + counts (from Postgres)
//!   POST /api/run                force a transcription batch run (sudo systemctl)
//!   POST /api/snippets/{id}/pin  toggle the "important" (never-delete) tag
//!   POST /api/archive            {"older_than_days": N} archive (pinned protected)
//!   POST /api/delete             {"older_than_days": N} and/or {"ids": [...]} (pinned protected)
//!   GET  /media/*                clips + gifs (Range supported)
//!
//! Snippets + processed-file tracking live in PostgreSQL (FW_DATABASE_URL).
//! Config via env: FW_STATE_DIR, FW_LISTEN, FW_CAMERAS, FW_DATABASE_URL.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use axum::extract::{Path as UrlPath, Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Json};
use axum::routing::{get, post};
use axum::Router;
use deadpool_postgres::Pool;
use fs2::FileExt;
use serde::Deserialize;
use serde_json::{json, Value};
use tower_http::services::ServeDir;

use frigate_whisper::db::{self, Snippet, SnippetFilters};
use frigate_whisper::write_json_atomic;

struct AppState {
    state_dir: PathBuf,
    cameras: Vec<String>,
    pool: Pool,
}

#[derive(Deserialize)]
struct SnippetQuery {
    camera: Option<String>,
    q: Option<String>,
    from: Option<String>,
    to: Option<String>,
    pinned: Option<String>,
    archived: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

#[derive(Deserialize)]
struct CleanupBody {
    older_than_days: Option<u64>,
    ids: Option<Vec<String>>,
}

#[tokio::main]
async fn main() {
    let state_dir = PathBuf::from(
        std::env::var("FW_STATE_DIR").unwrap_or_else(|_| "/var/lib/frigate-whisper".into()),
    );
    let listen = std::env::var("FW_LISTEN").unwrap_or_else(|_| "127.0.0.1:8973".into());
    let cameras: Vec<String> = std::env::var("FW_CAMERAS")
        .unwrap_or_default()
        .split_whitespace()
        .map(|s| s.to_string())
        .collect();
    let db_url = std::env::var("FW_DATABASE_URL")
        .unwrap_or_else(|_| panic!("FW_DATABASE_URL not set (postgres://user:pass@host:port/db)"));

    let pg_cfg: tokio_postgres::Config = db_url
        .parse()
        .expect("FW_DATABASE_URL must be a valid postgres URL");
    let mgr = deadpool_postgres::Manager::new(pg_cfg, tokio_postgres::NoTls);
    let pool = Pool::builder(mgr).build().expect("failed to build pool");

    // schema + one-time / catch-up import of legacy JSON state. The sync
    // `postgres` client spins up its own tokio runtime, which is not allowed
    // on a runtime thread; spawn_blocking moves it to the blocking pool where
    // nested runtimes are fine. Runs before the server starts serving.
    {
        let db_url = db_url.clone();
        let state_dir = state_dir.clone();
        tokio::task::spawn_blocking(move || {
            let mut sclient = postgres::Client::connect(&db_url, postgres::NoTls)
                .expect("connect postgres (migration)");
            sclient.batch_execute(db::SCHEMA_SQL).expect("schema");
            migrate_sync(&mut sclient, &state_dir).expect("migration");
        })
        .await
        .expect("migration task panicked");
    }

    let state = Arc::new(AppState { state_dir, cameras, pool });

    let app = Router::new()
        .route("/", get(index))
        .route("/api/snippets", get(api_snippets))
        .route("/api/status", get(api_status))
        .route("/api/run", post(api_run))
        .route("/api/snippets/:id/pin", post(api_pin))
        .route("/api/archive", post(api_archive))
        .route("/api/delete", post(api_delete))
        .nest_service("/media", ServeDir::new(state.state_dir.join("www")))
        .with_state(state);

    let addr: std::net::SocketAddr = listen.parse().expect("FW_LISTEN must be host:port");
    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind failed");
    eprintln!("fw-web listening on {addr}");
    axum::serve(listener, app).await.expect("server error");
}

fn read_json(path: &Path) -> Value {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or(Value::Null)
}

/// Import legacy snippets.json / processed.json into Postgres (once, or when
/// the JSON changes, e.g. a legacy run finishing afterwards). Sync client is
/// used because this runs once at startup before serving.
fn migrate_sync(client: &mut postgres::Client, state_dir: &Path) -> Result<(), String> {
    // One transaction around the whole import: 20k+ row upserts otherwise
    // cost 20k round trips (~1 min) instead of a couple of seconds.
    let mut tx = client.transaction().map_err(|e| e.to_string())?;
    let res = {
        // RefCell lets the four closures share the transaction (they run sequentially)
        let c = std::cell::RefCell::new(&mut tx);
    db::migrate_json(
        state_dir,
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

fn row_to_snippet(row: &tokio_postgres::Row) -> Snippet {
    Snippet {
        id: row.get("id"),
        camera: row.get("camera"),
        datetime: row.get("datetime"),
        datetime_local: row.get("datetime_local"),
        start: row.get("start_sec"),
        end: row.get("end_sec"),
        duration: row.get("duration"),
        text: row.get("text"),
        clip: row.get("clip"),
        gif: row.get("gif"),
        source: row.get("source"),
        processed_at: row.get("processed_at"),
        clip_ok: row.get("clip_ok"),
        gif_ok: row.get("gif_ok"),
        pinned: row.get("pinned"),
        archived: row.get("archived"),
    }
}

async fn index() -> Html<&'static str> {
    Html(include_str!("../../assets/index.html"))
}

async fn api_snippets(
    State(state): State<Arc<AppState>>,
    Query(q): Query<SnippetQuery>,
) -> Json<Value> {
    let limit = q.limit.unwrap_or(60).min(500);
    let offset = q.offset.unwrap_or(0);
    let filters = SnippetFilters {
        camera: q.camera,
        q: q.q,
        from: q.from,
        to: q.to,
        pinned: q.pinned.as_deref() == Some("1"),
        archived: match q.archived.as_deref() {
            Some("1") => Some(true),
            Some("all") => None,
            _ => Some(false), // default: live only
        },
        limit,
        offset,
    };

    let client = match state.pool.get().await {
        Ok(c) => c,
        Err(e) => return Json(json!({ "error": e.to_string() })),
    };
    let (where_sql, params) = db::where_sql(&filters);

    // count
    let count_sql = format!("SELECT count(*) FROM snippets {where_sql}");
    let p: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
        .iter()
        .map(|p| match p {
            db::PgParam::Text(s) => s as &(dyn tokio_postgres::types::ToSql + Sync),
            db::PgParam::Bool(b) => b as &(dyn tokio_postgres::types::ToSql + Sync),
        })
        .collect();
    let total: i64 = client
        .query_one(&count_sql, &p)
        .await
        .map(|r| r.get(0))
        .unwrap_or(0);

    // page
    let n = params.len() + 1;
    let list_sql = format!(
        "SELECT id, camera, datetime, datetime_local, start_sec, end_sec, duration, text,
                clip, gif, source, processed_at, clip_ok, gif_ok, pinned, archived
         FROM snippets {where_sql}
         ORDER BY datetime DESC LIMIT ${n}::int OFFSET ${}::int",
        n + 1
    );
    let mut p2: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
        .iter()
        .map(|p| match p {
            db::PgParam::Text(s) => s as &(dyn tokio_postgres::types::ToSql + Sync),
            db::PgParam::Bool(b) => b as &(dyn tokio_postgres::types::ToSql + Sync),
        })
        .collect();
    let limit_i = limit as i32;
    let offset_i = offset as i32;
    p2.push(&limit_i);
    p2.push(&offset_i);

    let mut snippets: Vec<Snippet> = Vec::new();
    if let Ok(rows) = client.query(&list_sql, &p2).await {
        for row in rows {
            snippets.push(row_to_snippet(&row));
        }
    }
    Json(json!({ "total": total, "offset": offset, "limit": limit, "snippets": snippets }))
}

async fn api_status(State(state): State<Arc<AppState>>) -> Json<Value> {
    let run_path = state.state_dir.join("run.json");
    let mut status = read_json(&run_path);

    // Liveness: "running" is only real while the transcribe process holds the
    // single-flight lock. The lock file lives in the state dir (a /run
    // RuntimeDirectory is deleted whenever the oneshot unit stops, which would
    // also hide any live run from us). If we can take the lock here, no
    // transcribe process is alive, so a running=true marker is stale (e.g. a
    // SIGKILLed run) - rewrite run.json so the UI clears immediately instead
    // of waiting for a timeout.
    if status.get("running").and_then(|v| v.as_bool()).unwrap_or(false) {
        let lock_path = state.state_dir.join("transcribe.lock");
        if let Ok(f) = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&lock_path)
        {
            if f.try_lock_exclusive().is_ok() {
                // lock was free: no run is in progress, marker is stale
                status["running"] = json!(false);
                status["message"] = json!("previous run interrupted");
                if !status["finished"].is_string() {
                    status["finished"] = json!(frigate_whisper::now_iso());
                }
                if status["duration_sec"].is_null() {
                    status["duration_sec"] = json!(0);
                }
                if status["files_processed"].is_null() {
                    status["files_processed"] = json!(status["files_scanned"].as_u64().unwrap_or(0));
                }
                let _ = write_json_atomic(&run_path, &status);
                // f drops here, releasing the probe lock
            }
        }
    }

    let client = state.pool.get().await.unwrap_or_else(|_| panic!("db"));
    let mut counts = json!({
        "cameras": state.cameras,
        "processed": 0i64, "total": 0i64, "pinned": 0i64, "archived": 0i64,
    });
    let q1 = client.query_one("SELECT count(*) FROM processed", &[]).await;
    let q2 = client.query_one("SELECT count(*) FROM snippets", &[]).await;
    let q3 = client.query_one("SELECT count(*) FROM snippets WHERE pinned", &[]).await;
    let q4 = client.query_one("SELECT count(*) FROM snippets WHERE archived", &[]).await;
    let n = |r: Result<tokio_postgres::Row, tokio_postgres::Error>| -> i64 {
        r.map(|row| row.get::<_, i64>(0)).unwrap_or(0)
    };
    counts["processed"] = json!(n(q1));
    counts["total"] = json!(n(q2));
    counts["pinned"] = json!(n(q3));
    counts["archived"] = json!(n(q4));
    Json(json!({ "status": status, "counts": counts }))
}

async fn api_run(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    if read_json(&state.state_dir.join("run.json"))
        .get("running")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
    {
        return (StatusCode::OK, Json(json!({ "ok": true, "already_running": true })));
    }
    // Absolute paths so the sudoers NOPASSWD rule matches exactly on NixOS
    // (sudo is setuid only via /run/wrappers/bin). Overridable for testing.
    let sudo = std::env::var("FW_SUDO").unwrap_or_else(|_| "/run/wrappers/bin/sudo".into());
    let systemctl =
        std::env::var("FW_SYSTEMCTL").unwrap_or_else(|_| "/run/current-system/sw/bin/systemctl".into());
    match Command::new(sudo)
        .args(["-n", &systemctl, "start", "--no-block", "frigate-transcribe.service"])
        .spawn()
    {
        Ok(_) => (StatusCode::OK, Json(json!({ "ok": true, "already_running": false }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "ok": false, "error": e.to_string() }))),
    }
}

async fn api_pin(
    State(state): State<Arc<AppState>>,
    UrlPath(id): UrlPath<String>,
) -> impl IntoResponse {
    let client = match state.pool.get().await {
        Ok(c) => c,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    };
    let res = client
        .query_opt("SELECT pinned FROM snippets WHERE id = $1::text", &[&id])
        .await;
    match res {
        Ok(Some(row)) => {
            let pinned: bool = row.get(0);
            let new_val = !pinned;
            let _ = client
                .execute(
                    "UPDATE snippets SET pinned = $2::boolean WHERE id = $1::text",
                    &[&id, &new_val],
                )
                .await;
            (StatusCode::OK, Json(json!({ "id": id, "pinned": new_val })))
        }
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({ "error": "not found" }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

/// Archive snippets older than N days (pinned ones are always protected).
async fn api_archive(
    State(state): State<Arc<AppState>>,
    Json(body): Json<CleanupBody>,
) -> impl IntoResponse {
    let days = body.older_than_days.unwrap_or(30);
    let cutoff = frigate_whisper::format_utc(frigate_whisper::now_epoch() - (days as i64) * 86_400);
    let client = match state.pool.get().await {
        Ok(c) => c,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    };
    match client
        .execute(
            "UPDATE snippets SET archived = TRUE
             WHERE datetime < $1::text AND pinned = FALSE AND archived = FALSE",
            &[&cutoff],
        )
        .await
    {
        Ok(n) => (StatusCode::OK, Json(json!({ "ok": true, "archived": n }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

/// Permanently delete snippets (pinned are always protected) and their media.
async fn api_delete(
    State(state): State<Arc<AppState>>,
    Json(body): Json<CleanupBody>,
) -> impl IntoResponse {
    let client = match state.pool.get().await {
        Ok(c) => c,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    };

    // collect ids matching the criteria (excluding pinned)
    let mut ids: Vec<String> = Vec::new();
    if let Some(list) = &body.ids {
        if let Ok(rows) = client
            .query(
                "SELECT id, clip, gif FROM snippets WHERE id = ANY($1::text[]) AND pinned = FALSE",
                &[list],
            )
            .await
        {
            for row in rows {
                let _ = remove_media(&state.state_dir, &row);
                ids.push(row.get(0));
            }
        }
    }
    if let Some(days) = body.older_than_days {
        let cutoff = frigate_whisper::format_utc(frigate_whisper::now_epoch() - (days as i64) * 86_400);
        if let Ok(rows) = client
            .query(
                "SELECT id, clip, gif FROM snippets WHERE datetime < $1::text AND pinned = FALSE",
                &[&cutoff],
            )
            .await
        {
            for row in rows {
                let _ = remove_media(&state.state_dir, &row);
                ids.push(row.get(0));
            }
        }
    }
    ids.sort();
    ids.dedup();

    if ids.is_empty() {
        return (StatusCode::OK, Json(json!({ "ok": true, "deleted": 0 })));
    }
    match client
        .execute("DELETE FROM snippets WHERE id = ANY($1::text[])", &[&ids])
        .await
    {
        Ok(n) => (StatusCode::OK, Json(json!({ "ok": true, "deleted": n }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

fn remove_media(state_dir: &Path, row: &tokio_postgres::Row) -> Result<(), String> {
    for key in ["clip", "gif"] {
        if let Ok(url) = row.try_get::<_, String>(key) {
            // "/media/clips/x.mp4" -> "$STATE/www/clips/x.mp4"
            if let Some(rel) = url.strip_prefix("/media/") {
                let p = state_dir.join("www").join(rel);
                if p.exists() {
                    let _ = std::fs::remove_file(&p);
                }
            }
        }
    }
    Ok(())
}
