# uwsgi-shutdown-manager

Closed-loop graceful shutdown manager and PID-1 supervisor for [uWSGI](https://uwsgi-docs.readthedocs.io/) on Kubernetes.

## Why

When Kubernetes terminates a Pod (during HPA scale-down, rolling updates, or node drains), kubelet sends `SIGTERM` concurrently with asynchronous `EndpointSlice` removal across `ingress-nginx`, Cilium / `kube-proxy`, and external load balancers.

uWSGI's `gracefully_kill_them_all` immediately closes the shared listening socket (`uwsgi_shutdown_all_sockets()`) via the first idle worker as soon as `SIGTERM` arrives, dropping any queued or newly routed connections (`HTTP 502` on non-idempotent `POST`s and `ConnectionResetError` on internal ClusterIP traffic).

`uwsgi-shutdown-manager` solves this **without a blind fixed `sleep`** by polling uWSGI's built-in JSON stats server (`127.0.0.1:1717`, TCP/HTTP/Unix) until:

- `delta(requests) == 0`
- `busy_workers == 0` (including threaded `cores[].in_request == 0`)
- `listen_queue == 0` (across global and per-socket queues)

for a continuous quiet window (default `3s`), bounded by a hard `max-drain` cap (default `20s`), and only then delivers **one** clean `SIGTERM` to uWSGI.

## Workspace Crates

The repository is structured into focused, minimal crates built primarily on the Rust standard library (`#![forbid(unsafe_code)]`, zero async runtime):

- **`crates/uwsgi-stats`** — Synchronous TCP / `stats-http` / Unix-socket client and strongly-typed JSON schema (`std::net`, `std::os::unix::net`, `serde`, `serde_json`).
- **`crates/uwsgi-drain`** — Pure, deterministic closed-loop drain state machine and driver (`StatsSource` and `Clock` traits for deterministic unit testing).
- **`crates/uwsgi-supervisor`** — Unix PID-1 process supervisor (`signal-hook`, `nix`, `std::process`): intercepts `SIGTERM`/`SIGINT`, absorbs duplicate `SIGTERM`s during drain (preventing uWSGI brutal kill), reaps orphaned grandchildren, and forwards one clean `SIGTERM`.
- **`crates/uwsgi-shutdown-manager`** — Thin CLI binary exposing `run` (PID-1 wrapper) and `drain` (`preStop` hook) modes.

## Usage

### Mode 1: PID-1 Supervisor (`run`) — No `preStop` Hook Needed

```yaml
spec:
  terminationGracePeriodSeconds: 105
  containers:
    - name: nova-osapi
      command:
        - uwsgi-shutdown-manager
        - run
        - --stats=127.0.0.1:1717
        - --quiet=3s
        - --max-drain=20s
        - --
        - uwsgi
        - --ini
        - /etc/nova/nova-api-uwsgi.ini
```

### Mode 2: Kubernetes `preStop` Hook (`drain`)

```yaml
spec:
  terminationGracePeriodSeconds: 105
  containers:
    - name: nova-osapi
      command: ["uwsgi", "--ini", "/etc/nova/nova-api-uwsgi.ini"]
      lifecycle:
        preStop:
          exec:
            command:
              - uwsgi-shutdown-manager
              - drain
              - --stats=127.0.0.1:1717
              - --quiet=3s
              - --max-drain=20s
```

### Environment Variables

All flags can also be configured via environment variables:

- `UWSGI_SHUTDOWN_STATS` (default: `127.0.0.1:1717`, also supports `http://...` and `unix:///path/to.sock`)
- `UWSGI_SHUTDOWN_QUIET` (default: `3s`)
- `UWSGI_SHUTDOWN_MAX_DRAIN` (default: `20s`)
- `UWSGI_SHUTDOWN_POLL_INTERVAL` (default: `250ms`)
- `UWSGI_SHUTDOWN_STATS_TIMEOUT` (default: `1s`)
- `UWSGI_SHUTDOWN_READINESS_DISABLE_FILE` (optional, e.g. `/tmp/healthcheck_disable`)
- `UWSGI_SHUTDOWN_LOG_LEVEL` (default: `info`)

## Development

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release --target x86_64-unknown-linux-musl --bin uwsgi-shutdown-manager
```

## License

Apache-2.0
