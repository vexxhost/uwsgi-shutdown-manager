// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nix::sys::signal::{self, Signal};
use nix::unistd::Pid;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener as AsyncTcpListener;
use tokio::process::Command;

const BIN: &str = env!("CARGO_BIN_EXE_uwsgi-shutdown-manager");

/// Mock uWSGI server in Python stdlib that faithfully reproduces uWSGI's
/// `uwsgi_shutdown_all_sockets()` behavior on SIGTERM (closes API listen socket
/// immediately on first SIGTERM, logs every SIGTERM to `sig_file`, and exits 99
/// if a duplicate SIGTERM ever arrives).
const MOCK_UWSGI_PY: &str = r#"
import http.server, json, os, signal, socketserver, sys, threading, time

api_port = int(sys.argv[1])
stats_port = int(sys.argv[2])
sig_file = sys.argv[3]
ready_file = sys.argv[4]

lock = threading.Lock()
state = {"requests": 0, "busy": 0, "sigterms": 0}
stop_event = threading.Event()

class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    allow_reuse_address = True
    daemon_threads = True

class ApiHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass
    def do_GET(self):
        with lock:
            state["busy"] += 1
        try:
            time.sleep(0.02)
            with lock:
                state["requests"] += 1
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(b"ok")
        finally:
            with lock:
                state["busy"] -= 1

class StatsHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass
    def do_GET(self):
        with lock:
            reqs = state["requests"]
            busy = state["busy"]
        payload = json.dumps({
            "version": "2.0.31",
            "listen_queue": 0,
            "sockets": [{"name": f"127.0.0.1:{api_port}", "proto": "http", "queue": 0}],
            "workers": [{
                "id": 1,
                "pid": os.getpid(),
                "accepting": 1,
                "requests": reqs,
                "status": "busy" if busy > 0 else "idle",
                "cores": [{"id": 0, "requests": reqs, "in_request": 1 if busy > 0 else 0}],
            }],
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(payload)

api_srv = ThreadedHTTPServer(("127.0.0.1", api_port), ApiHandler)
stats_srv = ThreadedHTTPServer(("127.0.0.1", stats_port), StatsHandler)

def on_sigterm(signum, frame):
    with lock:
        state["sigterms"] += 1
        count = state["sigterms"]
    with open(sig_file, "a") as f:
        f.write(f"SIGTERM:{count}\n")
        f.flush()
    if count > 1:
        os._exit(99)
    stop_event.set()
    threading.Thread(target=api_srv.shutdown, daemon=True).start()
    threading.Thread(target=stats_srv.shutdown, daemon=True).start()

signal.signal(signal.SIGTERM, on_sigterm)

t_api = threading.Thread(target=api_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
t_stats = threading.Thread(target=stats_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
t_api.start()
t_stats.start()

with open(ready_file, "w") as f:
    f.write("ready\n")

stop_event.wait()
t_api.join(timeout=5)
t_stats.join(timeout=5)
api_srv.server_close()
stats_srv.server_close()
sys.exit(0)
"#;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn temp_path(tag: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("uwsgi-sm-itest-{}-{tag}-{n}", std::process::id()))
}

async fn wait_for_file(path: &Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn child_pid(child: &tokio::process::Child) -> Pid {
    let pid = i32::try_from(child.id().expect("child has pid")).expect("pid fits i32");
    Pid::from_raw(pid)
}

#[tokio::test]
async fn run_mode_drains_tail_traffic_with_zero_dropped_requests() {
    let api_port = free_port();
    let stats_port = free_port();
    let sig_file = temp_path("sig");
    let ready_file = temp_path("ready");
    let disable_file = temp_path("disable");

    let mut child = Command::new(BIN)
        .args([
            "run",
            "--stats",
            &format!("http://127.0.0.1:{stats_port}"),
            "--quiet",
            "600ms",
            "--max-drain",
            "5s",
            "--poll-interval",
            "100ms",
            "--readiness-disable-file",
            disable_file.to_str().unwrap(),
            "--",
            "python3",
            "-c",
            MOCK_UWSGI_PY,
            &api_port.to_string(),
            &stats_port.to_string(),
            sig_file.to_str().unwrap(),
            ready_file.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    wait_for_file(&ready_file, Duration::from_secs(5)).await;

    let stop_traffic = Arc::new(AtomicBool::new(false));
    let ok_count = Arc::new(AtomicU64::new(0));
    let err_count = Arc::new(AtomicU64::new(0));

    let stop_clone = Arc::clone(&stop_traffic);
    let ok_clone = Arc::clone(&ok_count);
    let err_clone = Arc::clone(&err_count);
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let api_url = format!("http://127.0.0.1:{api_port}/");

    let client = tokio::spawn(async move {
        while !stop_clone.load(Ordering::Relaxed) {
            match http.get(&api_url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    ok_clone.fetch_add(1, Ordering::Relaxed);
                }
                _ => {
                    err_clone.fetch_add(1, Ordering::Relaxed);
                }
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    });

    tokio::time::sleep(Duration::from_millis(250)).await;
    let term_sent = Instant::now();
    signal::kill(child_pid(&child), Signal::SIGTERM).unwrap();

    // Keep sending tail requests for 800ms AFTER SIGTERM (simulating EndpointSlice lag).
    tokio::time::sleep(Duration::from_millis(800)).await;
    stop_traffic.store(true, Ordering::Relaxed);
    client.await.unwrap();

    let status = child.wait().await.unwrap();
    let total_elapsed = term_sent.elapsed();

    assert!(status.success(), "expected exit 0, got {status}");
    assert_eq!(
        err_count.load(Ordering::Relaxed),
        0,
        "expected ZERO dropped requests during drain"
    );
    assert!(
        ok_count.load(Ordering::Relaxed) >= 10,
        "expected >= 10 successful requests"
    );
    assert!(
        total_elapsed >= Duration::from_millis(1200) && total_elapsed < Duration::from_secs(4),
        "expected drain to finish shortly after traffic stopped + 600ms quiet (got {total_elapsed:?})"
    );
    assert!(
        disable_file.exists(),
        "readiness disable file must be created"
    );

    let sigs = std::fs::read_to_string(&sig_file).unwrap();
    assert_eq!(
        sigs.lines().collect::<Vec<_>>(),
        vec!["SIGTERM:1"],
        "child must receive exactly one SIGTERM"
    );

    let _ = std::fs::remove_file(&sig_file);
    let _ = std::fs::remove_file(&ready_file);
    let _ = std::fs::remove_file(&disable_file);
}

#[tokio::test]
async fn run_mode_absorbs_duplicate_sigterm_during_drain() {
    let api_port = free_port();
    let stats_port = free_port();
    let sig_file = temp_path("dup-sig");
    let ready_file = temp_path("dup-ready");

    let mut child = Command::new(BIN)
        .args([
            "run",
            "--stats",
            &format!("http://127.0.0.1:{stats_port}"),
            "--quiet",
            "500ms",
            "--max-drain",
            "5s",
            "--poll-interval",
            "100ms",
            "--",
            "python3",
            "-c",
            MOCK_UWSGI_PY,
            &api_port.to_string(),
            &stats_port.to_string(),
            sig_file.to_str().unwrap(),
            ready_file.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    wait_for_file(&ready_file, Duration::from_secs(5)).await;

    let pid = child_pid(&child);
    signal::kill(pid, Signal::SIGTERM).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    signal::kill(pid, Signal::SIGTERM).unwrap();

    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let resp = http
        .get(format!("http://127.0.0.1:{api_port}/"))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());

    let status = child.wait().await.unwrap();
    assert!(status.success(), "expected exit 0, got {status}");
    let sigs = std::fs::read_to_string(&sig_file).unwrap();
    assert_eq!(sigs.lines().collect::<Vec<_>>(), vec!["SIGTERM:1"]);

    let _ = std::fs::remove_file(&sig_file);
    let _ = std::fs::remove_file(&ready_file);
}

#[tokio::test]
async fn run_mode_enforces_max_drain_cap_under_continuous_traffic() {
    let api_port = free_port();
    let stats_port = free_port();
    let sig_file = temp_path("cap-sig");
    let ready_file = temp_path("cap-ready");

    let mut child = Command::new(BIN)
        .args([
            "run",
            "--stats",
            &format!("http://127.0.0.1:{stats_port}"),
            "--quiet",
            "500ms",
            "--max-drain",
            "1s",
            "--poll-interval",
            "100ms",
            "--",
            "python3",
            "-c",
            MOCK_UWSGI_PY,
            &api_port.to_string(),
            &stats_port.to_string(),
            sig_file.to_str().unwrap(),
            ready_file.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    wait_for_file(&ready_file, Duration::from_secs(5)).await;

    let stop = Arc::new(AtomicBool::new(false));
    let stop_clone = Arc::clone(&stop);
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let api_url = format!("http://127.0.0.1:{api_port}/");

    let client = tokio::spawn(async move {
        while !stop_clone.load(Ordering::Relaxed) {
            let _ = http.get(&api_url).send().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    let started = Instant::now();
    signal::kill(child_pid(&child), Signal::SIGTERM).unwrap();

    let status = child.wait().await.unwrap();
    let elapsed = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    client.await.unwrap();

    assert!(status.success(), "expected exit 0, got {status}");
    assert!(
        elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(3),
        "expected max_drain (~1s) cap, got {elapsed:?}"
    );

    let _ = std::fs::remove_file(&sig_file);
    let _ = std::fs::remove_file(&ready_file);
}

#[tokio::test]
async fn run_mode_propagates_child_crash_exit_code() {
    let status = Command::new(BIN)
        .args(["run", "--", "sh", "-c", "exit 17"])
        .status()
        .await
        .unwrap();
    assert_eq!(status.code(), Some(17));
}

#[tokio::test]
async fn drain_mode_waits_for_quiet_and_creates_readiness_file() {
    let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let disable_file = temp_path("drain-disable");

    let req_counter = Arc::new(AtomicU64::new(10));
    let req_clone = Arc::clone(&req_counter);

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut conn, _)) = listener.accept().await else {
                break;
            };
            let r = req_clone.load(Ordering::Relaxed);
            tokio::spawn(async move {
                let mut buf = [0u8; 512];
                let _ = conn.read(&mut buf).await;
                let body = format!(
                    r#"{{"listen_queue":0,"workers":[{{"id":1,"status":"idle","requests":{r}}}]}}"#
                );
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = conn.write_all(resp.as_bytes()).await;
            });
        }
    });

    let req_bump = Arc::clone(&req_counter);
    let traffic = tokio::spawn(async move {
        for _ in 0..4 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            req_bump.fetch_add(1, Ordering::Relaxed);
        }
    });

    let started = Instant::now();
    let status = Command::new(BIN)
        .args([
            "drain",
            "--stats",
            &format!("http://{addr}"),
            "--quiet",
            "500ms",
            "--max-drain",
            "5s",
            "--poll-interval",
            "100ms",
            "--readiness-disable-file",
            disable_file.to_str().unwrap(),
        ])
        .status()
        .await
        .unwrap();
    let elapsed = started.elapsed();

    traffic.await.unwrap();
    server.abort();

    assert!(status.success());
    assert!(disable_file.exists());
    assert!(
        elapsed >= Duration::from_millis(800) && elapsed < Duration::from_secs(3),
        "expected ~400ms traffic + 500ms quiet (got {elapsed:?})"
    );
    let _ = std::fs::remove_file(&disable_file);
}
