// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use nix::sys::signal::{self, Signal};
use nix::unistd::Pid;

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
    # Immediately close API listening socket just like uWSGI's uwsgi_shutdown_all_sockets().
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

fn wait_for_file(path: &Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {}",
            path.display()
        );
        thread::sleep(Duration::from_millis(25));
    }
}

fn http_get_ok(port: u16) -> Result<(), String> {
    let mut stream = TcpStream::connect_timeout(
        &format!("127.0.0.1:{port}").parse().unwrap(),
        Duration::from_secs(2),
    )
    .map_err(|e| format!("connect: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .map_err(|e| format!("timeout: {e}"))?;
    stream
        .write_all(b"GET / HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .map_err(|e| format!("write: {e}"))?;
    let mut resp = String::new();
    stream
        .read_to_string(&mut resp)
        .map_err(|e| format!("read: {e}"))?;
    if resp.starts_with("HTTP/1.0 200") || resp.starts_with("HTTP/1.1 200") {
        Ok(())
    } else {
        Err(format!("unexpected response: {resp:?}"))
    }
}

#[test]
fn run_mode_drains_tail_traffic_with_zero_dropped_requests() {
    let api_port = free_port();
    let stats_port = free_port();
    let sig_file = temp_path("sig");
    let ready_file = temp_path("ready");
    let disable_file = temp_path("disable");

    let mut child = Command::new(BIN)
        .args([
            "run",
            "--stats",
            &format!("127.0.0.1:{stats_port}"),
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
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    wait_for_file(&ready_file, Duration::from_secs(5));

    // Drive continuous traffic, send SIGTERM mid-flight, keep sending tail requests for 800ms
    // (simulating EndpointSlice/ingress propagation lag), then stop traffic.
    let stop_traffic = Arc::new(AtomicBool::new(false));
    let ok_count = Arc::new(AtomicU64::new(0));
    let err_count = Arc::new(AtomicU64::new(0));

    let stop_clone = Arc::clone(&stop_traffic);
    let ok_clone = Arc::clone(&ok_count);
    let err_clone = Arc::clone(&err_count);
    let client = thread::spawn(move || {
        while !stop_clone.load(Ordering::Relaxed) {
            match http_get_ok(api_port) {
                Ok(()) => {
                    ok_clone.fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => {
                    err_clone.fetch_add(1, Ordering::Relaxed);
                }
            }
            thread::sleep(Duration::from_millis(30));
        }
    });

    thread::sleep(Duration::from_millis(250));
    let term_sent = Instant::now();
    #[allow(clippy::cast_possible_wrap)]
    signal::kill(Pid::from_raw(child.id() as i32), Signal::SIGTERM).unwrap();

    // Keep sending tail requests for 800ms AFTER SIGTERM (would fail immediately without drain).
    thread::sleep(Duration::from_millis(800));
    stop_traffic.store(true, Ordering::Relaxed);
    client.join().unwrap();

    let status = child.wait().unwrap();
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

#[test]
fn run_mode_absorbs_duplicate_sigterm_during_drain() {
    let api_port = free_port();
    let stats_port = free_port();
    let sig_file = temp_path("dup-sig");
    let ready_file = temp_path("dup-ready");

    let mut child = Command::new(BIN)
        .args([
            "run",
            "--stats",
            &format!("127.0.0.1:{stats_port}"),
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

    wait_for_file(&ready_file, Duration::from_secs(5));

    #[allow(clippy::cast_possible_wrap)]
    let pid = Pid::from_raw(child.id() as i32);
    signal::kill(pid, Signal::SIGTERM).unwrap();
    thread::sleep(Duration::from_millis(100));
    signal::kill(pid, Signal::SIGTERM).unwrap();
    // API must STILL be serving during drain even after duplicate SIGTERM!
    assert!(http_get_ok(api_port).is_ok());

    let status = child.wait().unwrap();
    assert!(status.success(), "expected exit 0, got {status}");
    let sigs = std::fs::read_to_string(&sig_file).unwrap();
    assert_eq!(sigs.lines().collect::<Vec<_>>(), vec!["SIGTERM:1"]);

    let _ = std::fs::remove_file(&sig_file);
    let _ = std::fs::remove_file(&ready_file);
}

#[test]
fn run_mode_enforces_max_drain_cap_under_continuous_traffic() {
    let api_port = free_port();
    let stats_port = free_port();
    let sig_file = temp_path("cap-sig");
    let ready_file = temp_path("cap-ready");

    let mut child = Command::new(BIN)
        .args([
            "run",
            "--stats",
            &format!("127.0.0.1:{stats_port}"),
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

    wait_for_file(&ready_file, Duration::from_secs(5));

    let stop = Arc::new(AtomicBool::new(false));
    let stop_clone = Arc::clone(&stop);
    let client = thread::spawn(move || {
        while !stop_clone.load(Ordering::Relaxed) {
            let _ = http_get_ok(api_port);
            thread::sleep(Duration::from_millis(20));
        }
    });

    thread::sleep(Duration::from_millis(100));
    let started = Instant::now();
    #[allow(clippy::cast_possible_wrap)]
    signal::kill(Pid::from_raw(child.id() as i32), Signal::SIGTERM).unwrap();

    let status = child.wait().unwrap();
    let elapsed = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    client.join().unwrap();

    assert!(status.success(), "expected exit 0, got {status}");
    assert!(
        elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(3),
        "expected max_drain (~1s) cap, got {elapsed:?}"
    );

    let _ = std::fs::remove_file(&sig_file);
    let _ = std::fs::remove_file(&ready_file);
}

#[test]
fn run_mode_propagates_child_crash_exit_code() {
    let status = Command::new(BIN)
        .args(["run", "--", "sh", "-c", "exit 17"])
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(17));
}

#[test]
fn drain_mode_waits_for_quiet_and_creates_readiness_file() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let disable_file = temp_path("drain-disable");

    let stop_srv = Arc::new(AtomicBool::new(false));
    let stop_clone = Arc::clone(&stop_srv);
    let req_counter = Arc::new(AtomicU64::new(10));
    let req_clone = Arc::clone(&req_counter);

    let server = thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        while !stop_clone.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut conn, _)) => {
                    let mut buf = [0u8; 256];
                    let _ = conn.read(&mut buf);
                    let r = req_clone.load(Ordering::Relaxed);
                    let body = format!(
                        r#"{{"listen_queue":0,"workers":[{{"id":1,"status":"idle","requests":{r}}}]}}"#
                    );
                    let resp =
                        format!("HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n{body}");
                    let _ = conn.write_all(resp.as_bytes());
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });

    // Simulate requests arriving for 400ms, then traffic stopping.
    let req_bump = Arc::clone(&req_counter);
    let traffic = thread::spawn(move || {
        for _ in 0..4 {
            thread::sleep(Duration::from_millis(100));
            req_bump.fetch_add(1, Ordering::Relaxed);
        }
    });

    let started = Instant::now();
    let status = Command::new(BIN)
        .args([
            "drain",
            "--stats",
            &addr.to_string(),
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
        .unwrap();
    let elapsed = started.elapsed();

    traffic.join().unwrap();
    stop_srv.store(true, Ordering::Relaxed);
    server.join().unwrap();

    assert!(status.success());
    assert!(disable_file.exists());
    assert!(
        elapsed >= Duration::from_millis(800) && elapsed < Duration::from_secs(3),
        "expected ~400ms traffic + 500ms quiet (got {elapsed:?})"
    );
    let _ = std::fs::remove_file(&disable_file);
}
