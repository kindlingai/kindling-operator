//! Fake `exlr8enc site --watch` for e2e: no encoding and no network beyond the pause targets.
//!
//! It runs the cooperative-pause loop of the real encoder over the `--pause-config` file the
//! operator renders (`prom`, `file`, `gpu_mem` targets) and reports the result on
//! `GET /status` (also `/`, `/metrics.json`) of `--metrics ADDR`; `GET /healthz` is a liveness probe.
//!
//! Test knobs (env): FAKE_ENCODER_IDLE_SECS (resume cooldown; default `min(idle_secs, 5)` so a
//! test need not wait the 600 s the operator renders), FAKE_ENCODER_POLL_MS (default
//! `min(poll_secs * 1000, 500)`), FAKE_GPU_FREE_GIB (the stub device behind `gpu_mem`; default 1024).

use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

use crate::{env_u64, exit_on_signal, json_reply, reply};

/// What `/status` reports; rewritten by `Pause::step`.
#[derive(Default)]
struct Status {
    paused: bool,
    idle_remaining: f64,
    transitions: u64,
    targets: Vec<Value>,
}

struct Pause {
    config: Value,
    idle: f64,
    clear_since: Option<Instant>,
}

impl Pause {
    /// Probe every target once. Any busy target pauses at once; resuming waits `idle` seconds
    /// after the last busy probe.
    async fn step(&mut self, status: &Mutex<Status>) {
        let targets = probe_all(&self.config).await;
        let busy = targets.iter().any(|t| t["busy"] == true);
        let mut s = status.lock().unwrap();
        let was = s.paused;
        if busy {
            self.clear_since = None;
            s.paused = true;
            s.idle_remaining = 0.0;
        } else if s.paused {
            let since = *self.clear_since.get_or_insert_with(Instant::now);
            s.idle_remaining = (self.idle - since.elapsed().as_secs_f64()).max(0.0);
            s.paused = s.idle_remaining > 0.0;
        }
        s.transitions += u64::from(s.paused != was);
        s.targets = targets;
    }
}

pub async fn site(args: &[String]) {
    let (mut metrics, mut key_file, mut pause_config, mut job) = (None, None, None, None);
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--metrics" => metrics = it.next().cloned(),
            "--key-file" => key_file = it.next().cloned(),
            "--pause-config" => pause_config = it.next().cloned(),
            "--job" => job = it.next().cloned(),
            _ => {}
        }
    }
    // The key file proves the operator mounted the Secret; the key itself is never used.
    let key_file = key_file.unwrap_or_else(|| die("--key-file is required"));
    if std::fs::read_to_string(&key_file).map_or(true, |k| k.trim().is_empty()) {
        die(&format!("empty or unreadable key file {key_file}"));
    }
    let config: Value = match pause_config {
        None => json!({}),
        Some(p) => std::fs::read_to_string(&p)
            .map_err(|e| e.to_string())
            .and_then(|s| serde_json::from_str(&s).map_err(|e| e.to_string()))
            .unwrap_or_else(|e| die(&format!("pause config {p}: {e}"))),
    };
    exit_on_signal();

    let poll_ms = env_u64(
        "FAKE_ENCODER_POLL_MS",
        (config["poll_secs"].as_u64().unwrap_or(2) * 1000).min(500),
    );
    let idle = env_u64(
        "FAKE_ENCODER_IDLE_SECS",
        config["idle_secs"].as_u64().unwrap_or(60).min(5),
    ) as f64;
    let status = Arc::new(Mutex::new(Status::default()));
    let mut pause = Pause {
        config,
        idle,
        clear_since: None,
    };
    // The first probe finishes before anything listens: a busy target means paused from the start.
    pause.step(&status).await;
    let shared = status.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(poll_ms.max(10))).await;
            pause.step(&shared).await;
        }
    });
    eprintln!("fake-exlr8enc site job={job:?} metrics={metrics:?}");
    let Some(addr) = metrics else {
        return std::future::pending().await;
    };
    let bind = addr
        .strip_prefix(':')
        .map_or(addr.clone(), |p| format!("0.0.0.0:{p}"));
    let listener = TcpListener::bind(&bind)
        .await
        .unwrap_or_else(|e| die(&format!("bind {bind}: {e}")));
    loop {
        if let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(handle(sock, status.clone(), job.clone()));
        }
    }
}

fn die(msg: &str) -> ! {
    eprintln!("fake-exlr8enc: {msg}");
    std::process::exit(2)
}

async fn probe_all(config: &Value) -> Vec<Value> {
    let default_on_error = config["on_error"].as_str().unwrap_or("pause");
    let mut out = vec![];
    for t in config["targets"].as_array().into_iter().flatten() {
        let probed = tokio::time::timeout(Duration::from_secs(3), probe(t))
            .await
            .unwrap_or_else(|_| Err("timeout".into()));
        let on_error = t["on_error"].as_str().unwrap_or(default_on_error);
        let (busy, value, error) = match probed {
            Ok((busy, value)) => (busy, Some(value), None),
            Err(e) => (on_error != "resume", None, Some(e)),
        };
        out.push(json!({"name": t["name"], "kind": t["kind"], "busy": busy, "value": value, "error": error}));
    }
    out
}

/// `Ok((busy, value))` for one pause target; `Err` is a probe failure.
async fn probe(t: &Value) -> Result<(bool, f64), String> {
    match t["kind"].as_str() {
        Some("file") => {
            let exists = Path::new(t["path"].as_str().ok_or("file target without path")?).exists();
            Ok((exists, f64::from(u8::from(exists))))
        }
        // The stub device: FAKE_GPU_FREE_GIB of free memory.
        Some("gpu_mem") => {
            let free = env_u64("FAKE_GPU_FREE_GIB", 1024) as f64;
            Ok((free < t["min_free_gib"].as_f64().unwrap_or(0.0), free))
        }
        Some("prom") => {
            let url = t["url"].as_str().ok_or("prom target without url")?;
            let token = match t["bearer_token_file"].as_str() {
                Some(p) => Some(std::fs::read_to_string(p).map_err(|e| format!("{p}: {e}"))?),
                None => None,
            };
            let body = http_get(url, token.as_deref().map(str::trim)).await?;
            let names = t["metrics"]
                .as_array()
                .ok_or("prom target without metrics")?;
            let mut sum = 0.0;
            for name in names.iter().filter_map(Value::as_str) {
                let vals: Vec<f64> = body
                    .lines()
                    .filter_map(|l| {
                        let rest = l.strip_prefix(name)?;
                        let value = match rest.strip_prefix('{') {
                            Some(labels) => labels.split_once('}')?.1,
                            None => rest,
                        };
                        // Whitespace must follow the name, so `a_total` does not match `a`.
                        if !value.starts_with(' ') {
                            return None;
                        }
                        value.split_whitespace().next()?.parse().ok()
                    })
                    .collect();
                if vals.is_empty() {
                    return Err(format!("metric {name} missing"));
                }
                sum += vals.iter().sum::<f64>();
            }
            Ok((sum > t["gt"].as_f64().unwrap_or(0.0), sum))
        }
        other => Err(format!("unsupported target kind {other:?}")),
    }
}

/// Plain `http://host:port/path` GET with an optional bearer token; the body of a 2xx answer.
async fn http_get(url: &str, bearer: Option<&str>) -> Result<String, String> {
    let rest = url.strip_prefix("http://").ok_or("only http:// targets")?;
    let (host, path) = rest
        .split_once('/')
        .map_or((rest, "/".to_string()), |(h, p)| (h, format!("/{p}")));
    let mut sock = TcpStream::connect(host)
        .await
        .map_err(|e| format!("{host}: {e}"))?;
    let auth = bearer.map_or(String::new(), |t| format!("Authorization: Bearer {t}\r\n"));
    sock.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: {host}\r\n{auth}Connection: close\r\n\r\n")
            .as_bytes(),
    )
    .await
    .map_err(|e| e.to_string())?;
    let mut raw = Vec::new();
    sock.read_to_end(&mut raw)
        .await
        .map_err(|e| e.to_string())?;
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text.split_once("\r\n\r\n").ok_or("malformed response")?;
    let code = head.split(' ').nth(1).unwrap_or("");
    if !code.starts_with('2') {
        return Err(format!("{host} answered {code}"));
    }
    Ok(body.to_string())
}

async fn handle(mut sock: TcpStream, status: Arc<Mutex<Status>>, job: Option<String>) {
    let mut buf = [0u8; 4096];
    let Ok(n) = sock.read(&mut buf).await else {
        return;
    };
    let head = String::from_utf8_lossy(&buf[..n]);
    let path = head
        .split(' ')
        .nth(1)
        .unwrap_or("")
        .split('?')
        .next()
        .unwrap_or("");
    let out = match path {
        "/healthz" => reply(200, "text/plain", "ok"),
        "/" | "/status" | "/metrics.json" => {
            let s = status.lock().unwrap();
            // Same fields the operator's `derive` reads (`worker.paused`, `worker.state`).
            json_reply(
                200,
                json!({
                    "worker": {"state": if s.paused { "paused" } else { "encoding" }, "paused": s.paused, "job": job},
                    "pause": {"paused": s.paused, "idle_remaining_seconds": s.idle_remaining,
                              "transitions": s.transitions, "targets": s.targets},
                }),
            )
        }
        _ => json_reply(404, json!({"error": "not found"})),
    };
    let _ = sock.write_all(out.as_bytes()).await;
}
