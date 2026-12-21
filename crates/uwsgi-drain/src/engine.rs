// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::path::Path;
use std::time::Duration;

use thiserror::Error;
use tokio::fs::OpenOptions;
use tokio::time::{self, Instant};
use tracing::{debug, info, warn};
use uwsgi_stats_client::{Client, Error as ClientError};
use uwsgi_stats_protocol::Snapshot;

use crate::{ConfigError, DrainConfig};

/// Async source of uWSGI stats [`Snapshot`]s.
pub trait StatsSource {
    /// Fetch the latest stats snapshot.
    fn fetch(&mut self) -> impl Future<Output = Result<Snapshot, ClientError>>;
}

impl StatsSource for Client {
    fn fetch(&mut self) -> impl Future<Output = Result<Snapshot, ClientError>> {
        Client::fetch(self)
    }
}

/// Errors returned by [`drain`].
#[derive(Debug, Error)]
pub enum Error {
    #[error("invalid drain configuration: {0}")]
    InvalidConfig(#[from] ConfigError),
}

/// Why the drain phase ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// Zero new requests, zero busy workers, and zero queued connections held for `quiet_period`.
    Drained,
    /// Total drain time reached `max_drain`.
    MaxDrainReached,
}

/// Summary returned when draining completes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub reason: Reason,
    pub elapsed: Duration,
    pub polls: u64,
    pub poll_errors: u64,
    pub last_snapshot: Option<Snapshot>,
}

/// Pure state machine tracking quiet-window convergence across snapshots.
#[derive(Debug, Clone)]
pub struct State {
    quiet_period: Duration,
    last_requests: Option<u64>,
    quiet_since: Option<Instant>,
}

impl State {
    /// Create a fresh drain state machine requiring `quiet_period` of continuous idleness.
    #[must_use]
    pub fn new(quiet_period: Duration) -> Self {
        Self {
            quiet_period,
            last_requests: None,
            quiet_since: None,
        }
    }

    /// Observe a snapshot at `now`. Returns `true` once `quiet_period` has elapsed cleanly.
    pub fn observe(&mut self, now: Instant, snapshot: &Snapshot) -> bool {
        let total_requests = snapshot.total_requests();
        let busy = snapshot.busy_workers();
        let queue = snapshot.pending_queue();

        let requests_changed = self
            .last_requests
            .is_some_and(|prev| total_requests != prev);
        self.last_requests = Some(total_requests);

        if busy > 0 || queue > 0 || requests_changed {
            self.quiet_since = None;
            return false;
        }

        let quiet_since = *self.quiet_since.get_or_insert(now);
        now.saturating_duration_since(quiet_since) >= self.quiet_period
    }

    /// Reset the quiet timer after a transient stats-socket error.
    pub fn record_poll_error(&mut self) {
        self.quiet_since = None;
    }

    /// Elapsed duration spent consecutively quiet, if any.
    #[must_use]
    pub fn quiet_elapsed(&self, now: Instant) -> Duration {
        self.quiet_since
            .map_or(Duration::ZERO, |since| now.saturating_duration_since(since))
    }
}

/// Run the closed-loop async drain until traffic quiets down or `max_drain` expires.
///
/// Callers supervising a child process can cancel this future via `tokio::select!`
/// if the supervised child exits early.
///
/// # Errors
///
/// Returns [`Error::InvalidConfig`] if `config` fails validation.
pub async fn drain<S: StatsSource>(source: &mut S, config: &DrainConfig) -> Result<Outcome, Error> {
    config.validate()?;

    if let Some(ref path) = config.readiness_disable_file {
        touch_readiness_disable_file(path).await;
    }

    let started = Instant::now();
    let deadline = started + config.max_drain;
    let mut state = State::new(config.quiet_period);
    let mut polls = 0u64;
    let mut poll_errors = 0u64;
    let mut last_snapshot = None;

    info!(
        quiet_ms = config.quiet_period.as_millis(),
        max_drain_ms = config.max_drain.as_millis(),
        poll_interval_ms = config.poll_interval.as_millis(),
        "starting uWSGI stats drain"
    );

    loop {
        let now = Instant::now();
        polls += 1;

        match source.fetch().await {
            Ok(snapshot) => {
                let busy = snapshot.busy_workers();
                let queue = snapshot.pending_queue();
                let requests = snapshot.total_requests();
                let done = state.observe(now, &snapshot);
                debug!(
                    polls,
                    requests,
                    busy,
                    queue,
                    quiet_ms = state.quiet_elapsed(now).as_millis(),
                    "polled uWSGI stats"
                );
                last_snapshot = Some(snapshot);

                if done {
                    let elapsed = now.saturating_duration_since(started);
                    info!(
                        elapsed_ms = elapsed.as_millis(),
                        polls, poll_errors, "uWSGI traffic drained cleanly"
                    );
                    return Ok(Outcome {
                        reason: Reason::Drained,
                        elapsed,
                        polls,
                        poll_errors,
                        last_snapshot,
                    });
                }
            }
            Err(err) => {
                poll_errors += 1;
                state.record_poll_error();
                warn!(
                    polls,
                    poll_errors,
                    error = %err,
                    "uWSGI stats poll failed; will retry until max_drain"
                );
            }
        }

        let after_poll = Instant::now();
        if after_poll >= deadline {
            let elapsed = after_poll.saturating_duration_since(started);
            warn!(
                elapsed_ms = elapsed.as_millis(),
                polls, poll_errors, "max drain timeout reached; proceeding with graceful shutdown"
            );
            return Ok(Outcome {
                reason: Reason::MaxDrainReached,
                elapsed,
                polls,
                poll_errors,
                last_snapshot,
            });
        }

        let remaining = deadline.saturating_duration_since(after_poll);
        time::sleep(config.poll_interval.min(remaining)).await;
    }
}

async fn touch_readiness_disable_file(path: &Path) {
    match OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(path)
        .await
    {
        Ok(_) => info!(path = %path.display(), "created readiness disable file"),
        Err(err) => warn!(
            path = %path.display(),
            error = %err,
            "failed to create readiness disable file; continuing drain"
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use uwsgi_stats_client::Endpoint;
    use uwsgi_stats_protocol::Worker;

    use super::*;

    struct ScriptedSource {
        responses: VecDeque<Result<Snapshot, ClientError>>,
        fallback: Snapshot,
    }

    impl ScriptedSource {
        fn new(responses: Vec<Result<Snapshot, ClientError>>, fallback: Snapshot) -> Self {
            Self {
                responses: responses.into(),
                fallback,
            }
        }
    }

    impl StatsSource for ScriptedSource {
        fn fetch(&mut self) -> impl Future<Output = Result<Snapshot, ClientError>> {
            std::future::ready(
                self.responses
                    .pop_front()
                    .unwrap_or_else(|| Ok(self.fallback.clone())),
            )
        }
    }

    fn snap(requests: u64, busy: bool, listen_queue: u64) -> Snapshot {
        Snapshot {
            listen_queue,
            workers: vec![Worker {
                id: 1,
                requests,
                status: if busy { "busy".into() } else { "idle".into() },
                ..Worker::default()
            }],
            ..Snapshot::default()
        }
    }

    fn fake_err() -> ClientError {
        ClientError::Io {
            endpoint: Endpoint::Tcp("127.0.0.1:1717".into()),
            source: std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn drains_after_quiet_period_when_already_idle() {
        let cfg = DrainConfig {
            quiet_period: Duration::from_secs(3),
            max_drain: Duration::from_secs(20),
            poll_interval: Duration::from_secs(1),
            readiness_disable_file: None,
        };
        let mut src = ScriptedSource::new(vec![], snap(100, false, 0));

        let out = drain(&mut src, &cfg).await.unwrap();
        assert_eq!(out.reason, Reason::Drained);
        assert_eq!(out.elapsed, Duration::from_secs(3));
        assert_eq!(out.polls, 4);
        assert_eq!(out.poll_errors, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn resets_quiet_timer_on_new_request_or_busy_worker_or_queue() {
        let cfg = DrainConfig {
            quiet_period: Duration::from_secs(2),
            max_drain: Duration::from_secs(20),
            poll_interval: Duration::from_secs(1),
            readiness_disable_file: None,
        };
        let mut src = ScriptedSource::new(
            vec![
                Ok(snap(10, false, 0)), // t=0: baseline idle
                Ok(snap(10, false, 0)), // t=1: quiet=1s
                Ok(snap(11, false, 0)), // t=2: new request resets quiet
                Ok(snap(11, true, 0)),  // t=3: busy worker resets quiet
                Ok(snap(11, false, 2)), // t=4: queue resets quiet
                Ok(snap(11, false, 0)), // t=5: quiet_since=5
                Ok(snap(11, false, 0)), // t=6: quiet=1s
                Ok(snap(11, false, 0)), // t=7: quiet=2s -> Drained
            ],
            snap(11, false, 0),
        );

        let out = drain(&mut src, &cfg).await.unwrap();
        assert_eq!(out.reason, Reason::Drained);
        assert_eq!(out.elapsed, Duration::from_secs(7));
    }

    #[tokio::test(start_paused = true)]
    async fn worker_respawn_counter_drop_resets_quiet_timer() {
        let cfg = DrainConfig {
            quiet_period: Duration::from_secs(2),
            max_drain: Duration::from_secs(20),
            poll_interval: Duration::from_secs(1),
            readiness_disable_file: None,
        };
        let mut src = ScriptedSource::new(
            vec![
                Ok(snap(500, false, 0)), // t=0
                Ok(snap(500, false, 0)), // t=1
                Ok(snap(0, false, 0)),   // t=2: worker respawn counter drop
                Ok(snap(0, false, 0)),   // t=3: quiet_since=3
                Ok(snap(0, false, 0)),   // t=4: quiet=1s
                Ok(snap(0, false, 0)),   // t=5: quiet=2s -> Drained
            ],
            snap(0, false, 0),
        );

        let out = drain(&mut src, &cfg).await.unwrap();
        assert_eq!(out.reason, Reason::Drained);
        assert_eq!(out.elapsed, Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn caps_at_max_drain_under_continuous_traffic() {
        let cfg = DrainConfig {
            quiet_period: Duration::from_secs(2),
            max_drain: Duration::from_secs(5),
            poll_interval: Duration::from_secs(1),
            readiness_disable_file: None,
        };
        let responses: Vec<_> = (1..=20).map(|n| Ok(snap(n, false, 0))).collect();
        let mut src = ScriptedSource::new(responses, snap(99, true, 0));

        let out = drain(&mut src, &cfg).await.unwrap();
        assert_eq!(out.reason, Reason::MaxDrainReached);
        assert_eq!(out.elapsed, Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn tolerates_transient_poll_errors_and_recovers() {
        let cfg = DrainConfig {
            quiet_period: Duration::from_secs(2),
            max_drain: Duration::from_secs(10),
            poll_interval: Duration::from_secs(1),
            readiness_disable_file: None,
        };
        let mut src = ScriptedSource::new(
            vec![
                Ok(snap(10, false, 0)), // t=0
                Err(fake_err()),        // t=1: resets quiet
                Ok(snap(10, false, 0)), // t=2: quiet_since=2
                Ok(snap(10, false, 0)), // t=3: quiet=1s
                Ok(snap(10, false, 0)), // t=4: quiet=2s -> Drained
            ],
            snap(10, false, 0),
        );

        let out = drain(&mut src, &cfg).await.unwrap();
        assert_eq!(out.reason, Reason::Drained);
        assert_eq!(out.poll_errors, 1);
        assert_eq!(out.elapsed, Duration::from_secs(4));
    }

    #[tokio::test(start_paused = true)]
    async fn creates_readiness_disable_file_on_start() {
        let disable_path =
            std::env::temp_dir().join(format!("uwsgi-drain-disable-{}.tmp", std::process::id()));
        let _ = std::fs::remove_file(&disable_path);

        let cfg = DrainConfig {
            quiet_period: Duration::ZERO,
            max_drain: Duration::from_secs(1),
            poll_interval: Duration::from_millis(100),
            readiness_disable_file: Some(disable_path.clone()),
        };
        let mut src = ScriptedSource::new(vec![], snap(0, false, 0));
        let out = drain(&mut src, &cfg).await.unwrap();

        assert_eq!(out.reason, Reason::Drained);
        assert!(disable_path.exists());
        let _ = std::fs::remove_file(&disable_path);
    }
}
