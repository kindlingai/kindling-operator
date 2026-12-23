//! Fake `tesserax` for e2e: same CLI surface the operator renders, no model.
//!
//! Env: FAKE_FETCH_MS (port closed, like weight fetch; default 0), FAKE_LOAD_MS
//! (`/health` 503 with progress; default 3000), FAKE_BYTES (default 1 GiB),
//! FAKE_MACHINE (`machine` output override), FAKE_DEVICE_GB, FAKE_HOST_AVAILABLE_GB.
//!
//! Chat latency: FAKE_REQUEST_MS (default 50) unless a request carries `X-Fake-Delay-Ms: <ms>` or a
//! JSON body field `fake_delay_ms` (capped at 10 min). FAKE_SLOTS (default 0 = unlimited) bounds
//! concurrent chats; the rest count in `tessera:requests_waiting`.
//!
//! `site ...` runs a fake `exlr8enc site --watch` (see `encoder.rs`) so the same image serves e2e
//! encoders.

mod encoder;

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut recipe = PathBuf::from("/recipe");
    let mut i = 0;
    if args.first().map(String::as_str) == Some("--recipe") {
        if let Some(dir) = args.get(1) {
            recipe = dir.into();
        }
        i = 2;
    }
    match args.get(i).map(String::as_str) {
        Some("machine") => machine(),
        Some("--version") => println!("tesserax 0.7.2"),
        Some("--cli-json") => println!("{}", cli_json()),
        // The compactMemory init container runs this; nothing to compact here.
        Some("compact-memory") => {}
        Some("serve") => tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(serve(&recipe, &args[i + 1..])),
        Some("site") => tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(encoder::site(&args[i + 1..])),
        other => {
            eprintln!("fake-tesserax: unsupported command {other:?}");
            std::process::exit(2);
        }
    }
}

/// What this fake serves, in the shape of `tesserax --cli-json`: the node agent reports it and
/// the gateway routes by it.
fn cli_json() -> Value {
    json!({
        "schema": 1,
        "routes": [{"method": "POST", "path": "/v1/chat/completions", "workload": "llm", "generation": true}],
        "recipe": {"remote_allow": ["served_model_name"], "remote_checked": [], "remote_extra": []},
    })
}

fn machine() {
    if let Ok(raw) = std::env::var("FAKE_MACHINE")
        && !raw.trim().is_empty()
    {
        return println!("{}", raw.trim());
    }
    let gb = |k: &str| env_u64(k, 128) as f64;
    println!(
        "{}",
        json!({
            "os": std::env::consts::OS, "arch": std::env::consts::ARCH,
            "device": "Fake GPU 128GB", "backend": "cuda", "device_arch": "sm_121",
            "driver": "580.95", "shares_host_memory": false,
            "device_memory_gb": gb("FAKE_DEVICE_GB"), "device_free_gb": gb("FAKE_DEVICE_GB"),
            "host_memory_gb": 128.0, "host_available_gb": gb("FAKE_HOST_AVAILABLE_GB"),
        })
    );
}

struct State {
    name: String,
    key: Option<String>,
    started: Instant,
    load_ms: u64,
    bytes: u64,
    running: AtomicUsize,
    prompt: AtomicU64,
    generation: AtomicU64,
    chats: AtomicU64,
    waiting: AtomicUsize,
    slots: Option<tokio::sync::Semaphore>,
}

/// Exit 0 on SIGTERM/SIGINT, like the real binaries' clean shutdown.
fn exit_on_signal() {
    tokio::spawn(async {
        use tokio::signal::unix::{SignalKind, signal};
        let (mut term, mut int) = (
            signal(SignalKind::terminate()).unwrap(),
            signal(SignalKind::interrupt()).unwrap(),
        );
        tokio::select! { _ = term.recv() => {}, _ = int.recv() => {} }
        std::process::exit(0);
    });
}

/// `--served-model-name`, else recipe `[serve].served_model_name`, else recipe `name`.
fn default_name(recipe: &Path) -> String {
    let doc = ["recipe.toml", "model.json"]
        .iter()
        .find_map(|f| std::fs::read_to_string(recipe.join(f)).ok())
        .and_then(|s| kindling_core::recipe::parse_recipe(&s).ok())
        .unwrap_or_default();
    doc.get("serve")
        .and_then(|s| s.get("served_model_name"))
        .or_else(|| doc.get("name"))
        .and_then(|v| v.as_str())
        .unwrap_or("fake")
        .to_string()
}

async fn serve(recipe: &Path, args: &[String]) {
    let (mut host, mut port, mut name, mut key) = ("0.0.0.0".to_string(), 8080u16, None, None);
    let (mut mentat, mut head) = (None, None);
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let mut val = || it.next().cloned().unwrap_or_default();
        match a.as_str() {
            "--host" => host = val(),
            "--port" => port = val().parse().unwrap_or(8080),
            "--served-model-name" => name = Some(val()),
            "--api-key" => key = Some(val()),
            "--api-key-file" => {
                let path = val();
                let s = std::fs::read_to_string(&path).unwrap_or_default();
                if s.trim().is_empty() {
                    eprintln!("empty api key file {path}");
                    std::process::exit(2);
                }
                key = Some(s.trim().to_string());
            }
            "--mentat" => mentat = Some(val()),
            "--head" => head = Some(val()),
            _ => {}
        }
    }
    exit_on_signal();

    // A rank that is not the head holds the GPU but serves nothing, like a real follower.
    let host_of = |a: &str| {
        a.rsplit_once(':')
            .map_or(a.to_string(), |(h, _)| h.to_string())
    };
    if let (Some(m), Some(h)) = (&mentat, &head)
        && host_of(m) != host_of(h)
    {
        eprintln!("follower: waiting for head {h}");
        std::future::pending::<()>().await;
    }

    tokio::time::sleep(Duration::from_millis(env_u64("FAKE_FETCH_MS", 0))).await;
    let listener = TcpListener::bind((host.as_str(), port))
        .await
        .unwrap_or_else(|e| {
            eprintln!("bind {host}:{port}: {e}");
            std::process::exit(1)
        });
    let state = Arc::new(State {
        name: name.unwrap_or_else(|| default_name(recipe)),
        key,
        started: Instant::now(),
        load_ms: env_u64("FAKE_LOAD_MS", 3000),
        bytes: env_u64("FAKE_BYTES", 1 << 30),
        running: AtomicUsize::new(0),
        prompt: AtomicU64::new(0),
        generation: AtomicU64::new(0),
        chats: AtomicU64::new(0),
        waiting: AtomicUsize::new(0),
        slots: match env_u64("FAKE_SLOTS", 0) {
            0 => None,
            n => Some(tokio::sync::Semaphore::new(n as usize)),
        },
    });
    eprintln!("fake-tesserax serving {} on {host}:{port}", state.name);
    loop {
        if let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(handle(sock, state.clone()));
        }
    }
}

fn reply(status: u16, ctype: &str, body: &str) -> String {
    let reason = match status {
        200 => "OK",
        401 => "Unauthorized",
        404 => "Not Found",
        _ => "Service Unavailable",
    };
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn json_reply(status: u16, v: Value) -> String {
    reply(status, "application/json", &v.to_string())
}

async fn handle(mut sock: TcpStream, st: Arc<State>) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_end = loop {
        match sock.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break p + 4;
        }
        if buf.len() > 64 * 1024 {
            return;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let mut lines = head.lines();
    let mut first = lines.next().unwrap_or("").split(' ');
    let (method, path) = (
        first.next().unwrap_or(""),
        first.next().unwrap_or("").split('?').next().unwrap_or(""),
    );
    let header = |n: &str| {
        lines.clone().find_map(|l| {
            l.split_once(':')
                .filter(|(k, _)| k.eq_ignore_ascii_case(n))
                .map(|(_, v)| v.trim().to_string())
        })
    };
    let want = header("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0)
        .min(1 << 20);
    while buf.len() < head_end + want {
        match sock.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    }

    let elapsed = st.started.elapsed().as_millis() as u64;
    let ready = elapsed >= st.load_ms;
    let out = if path == "/health" {
        if ready {
            json_reply(200, json!({"status": "ok"}))
        } else {
            let done = st.bytes * elapsed / st.load_ms.max(1);
            json_reply(
                503,
                json!({"error": {"code": 503, "message": "the model is loading", "type": "unavailable_error"},
                       "progress": [{"id": 1, "parent": null, "name": "load model", "unit": "bytes",
                                     "done": done, "total": st.bytes}]}),
            )
        }
    } else if st
        .key
        .as_deref()
        .is_some_and(|k| header("authorization").as_deref() != Some(&format!("Bearer {k}")))
    {
        json_reply(
            401,
            json!({"error": {"code": 401, "message": "invalid api key"}}),
        )
    } else if method == "GET" && path == "/v1/models" {
        json_reply(
            200,
            json!({"object": "list", "data": [{"id": st.name, "object": "model", "owned_by": "tessera",
                   "max_model_len": 4096,
                   "resident": ready, "bytes": st.bytes, "load_seconds": st.load_ms as f64 / 1000.0, "loads": 1}]}),
        )
    } else if method == "GET" && path == "/metrics" {
        let g = |a: &AtomicU64| a.load(Relaxed);
        reply(
            200,
            "text/plain; version=0.0.4",
            &format!(
                "# TYPE tessera:prompt_tokens_total counter\ntessera:prompt_tokens_total {}\n\
                 # TYPE tessera:generation_tokens_total counter\ntessera:generation_tokens_total {}\n\
                 # TYPE tessera:chat_requests_total counter\ntessera:chat_requests_total {}\n\
                 # TYPE tessera:requests_running gauge\ntessera:requests_running {}\n\
                 # TYPE tessera:requests_waiting gauge\ntessera:requests_waiting {}\n",
                g(&st.prompt),
                g(&st.generation),
                g(&st.chats),
                st.running.load(Relaxed),
                st.waiting.load(Relaxed)
            ),
        )
    } else if method == "POST" && path == "/v1/chat/completions" {
        let ms = header("x-fake-delay-ms")
            .and_then(|v| v.parse().ok())
            .or_else(|| {
                serde_json::from_slice::<Value>(&buf[head_end..])
                    .ok()?
                    .get("fake_delay_ms")?
                    .as_u64()
            })
            .unwrap_or_else(|| env_u64("FAKE_REQUEST_MS", 50))
            .min(600_000);
        let _slot = match &st.slots {
            Some(s) => {
                st.waiting.fetch_add(1, Relaxed);
                let p = s.acquire().await.ok();
                st.waiting.fetch_sub(1, Relaxed);
                p
            }
            None => None,
        };
        st.running.fetch_add(1, Relaxed);
        tokio::time::sleep(Duration::from_millis(ms)).await;
        st.running.fetch_sub(1, Relaxed);
        st.chats.fetch_add(1, Relaxed);
        st.prompt.fetch_add(4, Relaxed);
        st.generation.fetch_add(8, Relaxed);
        json_reply(
            200,
            json!({"id": "fake", "object": "chat.completion", "model": st.name,
                   "choices": [{"index": 0, "finish_reason": "stop",
                                "message": {"role": "assistant", "content": "fake"}}],
                   "usage": {"prompt_tokens": 4, "completion_tokens": 8, "total_tokens": 12}}),
        )
    } else {
        json_reply(404, json!({"error": {"code": 404, "message": "not found"}}))
    };
    let _ = sock.write_all(out.as_bytes()).await;
}
