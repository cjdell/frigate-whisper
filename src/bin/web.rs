//! fw-web: frigate-whisper web UI (snippet browser + force-run button).
//!
//!   GET  /                  index page (embedded asset)
//!   GET  /api/snippets      ?camera=&q=&limit=&offset=
//!   GET  /api/status        run.json + counts
//!   POST /api/run           force a transcription batch run (sudo systemctl)
//!   GET  /media/*           clips + gifs (nginx aliases this in production;
//!                           the tower-http ServeDir here also supports Range
//!                           for standalone use / <video> seeking)
//!
//! Config via env: FW_STATE_DIR, FW_LISTEN, FW_CAMERAS.

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Json};
use axum::routing::{get, post};
use axum::Router;
use serde::Deserialize;
use serde_json::{json, Value};
use tower_http::services::ServeDir;

struct AppState {
    state_dir: PathBuf,
    cameras: Vec<String>,
}

#[derive(Deserialize)]
struct SnippetQuery {
    camera: Option<String>,
    q: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

#[tokio::main]
async fn main() {
    let state_dir = PathBuf::from(std::env::var("FW_STATE_DIR").unwrap_or_else(|_| "/var/lib/frigate-whisper".into()));
    let listen = std::env::var("FW_LISTEN").unwrap_or_else(|_| "127.0.0.1:8973".into());
    let cameras: Vec<String> = std::env::var("FW_CAMERAS")
        .unwrap_or_else(|_| "front_door back_yard".into())
        .split_whitespace()
        .map(|s| s.to_string())
        .collect();

    let state = Arc::new(AppState { state_dir: state_dir.clone(), cameras });

    let app = Router::new()
        .route("/", get(index))
        .route("/api/snippets", get(api_snippets))
        .route("/api/status", get(api_status))
        .route("/api/run", post(api_run))
        .nest_service("/media", ServeDir::new(state_dir.join("www")))
        .with_state(state);

    let addr: std::net::SocketAddr = listen.parse().expect("FW_LISTEN must be host:port");
    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind failed");
    eprintln!("fw-web listening on {addr}");
    axum::serve(listener, app).await.expect("server error");
}

fn read_json(path: &PathBuf) -> Value {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or(Value::Null)
}

fn snippet_map(state: &AppState) -> Value {
    read_json(&state.state_dir.join("snippets.json"))
        .get("snippets")
        .cloned()
        .unwrap_or_else(|| json!({}))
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
    let camera = q.camera.unwrap_or_default();
    let qtext = q.q.unwrap_or_default().to_lowercase();

    let mut items: Vec<Value> = match snippet_map(&state) {
        Value::Object(m) => m.into_values().collect(),
        _ => Vec::new(),
    };
    items.sort_by(|a, b| {
        let ka = a.get("datetime").and_then(|v| v.as_str()).unwrap_or("");
        let kb = b.get("datetime").and_then(|v| v.as_str()).unwrap_or("");
        kb.cmp(ka) // newest first
    });
    if !camera.is_empty() {
        items.retain(|s| s.get("camera").and_then(|v| v.as_str()) == Some(camera.as_str()));
    }
    if !qtext.is_empty() {
        items.retain(|s| {
            s.get("text")
                .and_then(|v| v.as_str())
                .map(|t| t.to_lowercase().contains(&qtext))
                .unwrap_or(false)
        });
    }
    let total = items.len();
    let page: Vec<Value> = items.into_iter().skip(offset).take(limit).collect();
    Json(json!({ "total": total, "offset": offset, "limit": limit, "snippets": page }))
}

async fn api_status(State(state): State<Arc<AppState>>) -> Json<Value> {
    let mut status = read_json(&state.state_dir.join("run.json"));
    // tolerate a run.json left "running" by a hard-killed process
    if status.get("running").and_then(|v| v.as_bool()).unwrap_or(false) {
        let stale = status
            .get("started")
            .and_then(|v| v.as_str())
            .and_then(|s| parse_utc_epoch(s))
            .map(|e| (now_epoch() - e) > 5400) // > 90 min
            .unwrap_or(false);
        if stale {
            status["running"] = json!(false);
            status["message"] = json!("previous run interrupted");
        }
    }
    let counts = json!({
        "snippets": snippet_map(&state).as_object().map(|m| m.len()).unwrap_or(0),
        "processed": read_json(&state.state_dir.join("processed.json"))
            .as_object().map(|m| m.len()).unwrap_or(0),
        "cameras": state.cameras,
    });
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

// ---- tiny UTC helpers (web only needs a coarse "now" for staleness) ----
fn now_epoch() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn parse_utc_epoch(iso: &str) -> Option<i64> {
    // "YYYY-MM-DDTHH:MM:SS[.fff](+00:00|Z)" -> epoch
    let iso = iso.strip_suffix('Z').unwrap_or(iso);
    let iso = iso.strip_suffix("+00:00").unwrap_or(iso);
    let (date, time) = iso.split_once('T')?;
    let (y, mo, d) = (date.get(0..4)?.parse::<i64>().ok()?, date.get(5..7)?.parse::<i64>().ok()?, date.get(8..10)?.parse::<i64>().ok()?);
    let (h, mi) = (time.get(0..2)?.parse::<i64>().ok()?, time.get(3..5)?.parse::<i64>().ok()?);
    let se = time.get(6..8)?.parse::<i64>().ok()?;
    let days = frigate_whisper::days_from_civil(y, mo, d);
    Some(days * 86_400 + h * 3600 + mi * 60 + se)
}
