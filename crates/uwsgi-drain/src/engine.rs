// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::fs::OpenOptions;
use std::path::Path;
use std::time::{Duration, Instant};

use thiserror::Error;
use tracing::{debug, info, warn};
use uwsgi_stats::{StatsClient, StatsError, StatsSnapshot};

use crate::{ConfigError, DrainConfig};

/// Source of uWSGI [`StatsSnapshot`]s.
pub trait StatsSource {
    /// Fetch the latest stats snapshot.
    fn fetch(&mut self) -> Result<StatsSnapshot, StatsError>;
}

impl StatsSource for StatsClient {
    fn fetch(&mut self) -> Result<StatsSnapshot, StatsError> {
        StatsClient::fetch(self)
    }
}

/// Monotonic clock abstraction enabling deterministic tests without real sleeps.
pub trait Clock {
    fn now(&self) -> Instant;
    fn sleep(&mut self, duration: Duration);
}

/// Production clock backed by [`std::time::Instant`] and [`std::thread::sleep`].
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep(&mut self, duration: Duration) {
        std::thread::sleep(duration);
    }
}

/// Errors returned by [`drain`] / [`drain_with`].
#[derive(Debug, Error)]
pub enum DrainError {
    #[error("invalid drain configuration: {0}")]
    InvalidConfig(#[from] ConfigError),
}

/// Why the drain phase ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainReason {
    /// No new requests, zero busy workers, and zero queued connections held for `quiet_period`.
    Drained,
    /// Total drain time reached `max_drain`.
    MaxDrainReached,
    /// The caller's abort predicate signaled that the target process has already exited.
    Aborted,
}

/// Final summary returned when draining completes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainOutcome {
    pub reason: DrainReason,
    pub elapsed: Duration,
    pub polls: u64,
    pub poll_errors: u64,
    pub last_snapshot: Option<StatsSnapshot>,
}

/// Pure, clock-driven state machine tracking quiet-window convergence.
#[derive(Debug, Clone)]
pub struct DrainState {
    quiet_period: Duration,
    last_requests: Option<u64>,
    quiet_since: Option<Instant>,
}

impl DrainState {
    /// Create a fresh drain state machine requiring `quiet_period` of continuous idleness.
    #[must_use]
    pub fn new(quiet_period: Duration) -> Self {
        Self {
            quiet_period,
            last_requests: None,
            quiet_since: None,
        }
    }

    /// Observe a stats snapshot at `now`. Returns `true` once the quiet period is satisfied.
    pub fn observe(&mut self, now: Instant, snapshot: &StatsSnapshot) -> bool {
        let total_requests = snapshot.total_requests();
        let busy = snapshot.busy_workers();
        let queue = snapshot.pending_queue();

        let requests_changed = match self.last_requests {
            // First observation establishes the baseline; if already idle we start the quiet clock.
            None => false,
            // Any change (increase OR decrease due to worker respawn) counts as activity.
            Some(prev) => total_requests != prev,
        };
        self.last_requests = Some(total_requests);

        if busy > 0 || queue > 0 || requests_changed {
            self.quiet_since = None;
            return false;
        }

        let quiet_since = *self.quiet_since.get_or_insert(now);
        now.saturating_duration_since(quiet_since) >= self.quiet_period
    }

    /// Reset the quiet timer (e.g. after a transient stats-socket error).
    pub fn record_poll_error(&mut self) {
        self.quiet_since = None;
    }

    /// Duration currently spent consecutively quiet, if any.
    #[must_use]
    pub fn quiet_elapsed(&self, now: Instant) -> Duration {
        self.quiet_since
            .map_or(Duration::ZERO, |since| now.saturating_duration_since(since))
    }
}

/// Run the closed-loop drain using the real system clock until drained or `max_drain` expires.
pub fn drain<S: StatsSource>(
    source: &mut S,
    config: &DrainConfig,
) -> Result<DrainOutcome, DrainError> {
    let mut clock = SystemClock;
    drain_with(source, config, &mut clock, || false)
}

/// Run the closed-loop drain with a custom [`Clock`] and abort predicate (`should_abort`).
pub fn drain_with<S, C, F>(
    source: &mut S,
    config: &DrainConfig,
    clock: &mut C,
    mut should_abort: F,
) -> Result<DrainOutcome, DrainError>
where
    S: StatsSource,
    C: Clock,
    F: FnMut() -> bool,
{
    config.validate()?;

    if let Some(ref path) = config.readiness_disable_file {
        touch_readiness_disable_file(path);
    }

    let started = clock.now();
    let deadline = started + config.max_drain;
    let mut state = DrainState::new(config.quiet_period);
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
        if should_abort() {
            let elapsed = clock.now().saturating_duration_since(started);
            info!(
                elapsed_ms = elapsed.as_millis(),
                polls, "drain aborted: target exited"
            );
            return Ok(DrainOutcome {
                reason: DrainReason::Aborted,
                elapsed,
                polls,
                poll_errors,
                last_snapshot,
            });
        }

        let now = clock.now();
        polls += 1;

        match source.fetch() {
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
                    return Ok(DrainOutcome {
                        reason: DrainReason::Drained,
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

        let after_poll = clock.now();
        if after_poll >= deadline {
            let elapsed = after_poll.saturating_duration_since(started);
            warn!(
                elapsed_ms = elapsed.as_millis(),
                polls, poll_errors, "max drain timeout reached; proceeding with graceful shutdown"
            );
            return Ok(DrainOutcome {
                reason: DrainReason::MaxDrainReached,
                elapsed,
                polls,
                poll_errors,
                last_snapshot,
            });
        }

        let remaining = deadline.saturating_duration_since(after_poll);
        clock.sleep(config.poll_interval.min(remaining));
    }
}

fn touch_readiness_disable_file(path: &Path) {
    match OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(path)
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

    use uwsgi_stats::{StatsEndpoint, WorkerStats};

    use super::*;

    struct FakeClock {
        now: Instant,
    }

    impl FakeClock {
        fn new() -> Self {
            Self {
                now: Instant::now(),
            }
        }
    }

    impl Clock for FakeClock {
        fn now(&self) -> Instant {
            self.now
        }

        fn sleep(&mut self, duration: Duration) {
            self.now += duration;
        }
    }

    struct ScriptedSource {
        responses: VecDeque<Result<StatsSnapshot, StatsError>>,
        fallback: StatsSnapshot,
    }

    impl ScriptedSource {
        fn new(responses: Vec<Result<StatsSnapshot, StatsError>>, fallback: StatsSnapshot) -> Self {
            Self {
                responses: responses.into(),
                fallback,
            }
        }
    }

    impl StatsSource for ScriptedSource {
        fn fetch(&mut self) -> Result<StatsSnapshot, StatsError> {
            self.responses
                .pop_front()
                .unwrap_or_else(|| Ok(self.fallback.clone()))
        }
    }

    fn snap(requests: u64, busy: bool, listen_queue: u64) -> StatsSnapshot {
        StatsSnapshot {
            listen_queue,
            workers: vec![WorkerStats {
                id: 1,
                requests,
                status: if busy { "busy".into() } else { "idle".into() },
                ..WorkerStats::default()
            }],
            ..StatsSnapshot::default()
        }
    }

    fn fake_err() -> StatsError {
        StatsError::Connect {
            endpoint: StatsEndpoint::Tcp {
                host: "127.0.0.1".into(),
                port: 1717,
            },
            source: std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused"),
        }
    }

    #[test]
    fn drains_immediately_after_quiet_period_when_already_idle() {
        let mut clock = FakeClock::new();
        let cfg = DrainConfig {
            quiet_period: Duration::from_secs(3),
            max_drain: Duration::from_secs(20),
            poll_interval: Duration::from_secs(1),
            readiness_disable_file: None,
        };
        let mut src = ScriptedSource::new(vec![], snap(100, false, 0));

        let out = drain_with(&mut src, &cfg, &mut clock, || false).unwrap();
        assert_eq!(out.reason, DrainReason::Drained);
        assert_eq!(out.elapsed, Duration::from_secs(3));
        assert_eq!(out.polls, 4);
        assert_eq!(out.poll_errors, 0);
    }

    #[test]
    fn resets_quiet_timer_on_new_request_or_busy_worker_or_queue() {
        let mut clock = FakeClock::new();
        let cfg = DrainConfig {
            quiet_period: Duration::from_secs(2),
            max_drain: Duration::from_secs(20),
            poll_interval: Duration::from_secs(1),
            readiness_disable_file: None,
        };
        let mut src = ScriptedSource::new(
            vec![
                Ok(snap(10, false, 0)), // t=0: baseline idle (quiet_since=0)
                Ok(snap(10, false, 0)), // t=1: quiet=1s
                Ok(snap(11, false, 0)), // t=2: new request! resets quiet
                Ok(snap(11, true, 0)),  // t=3: busy worker! resets quiet
                Ok(snap(11, false, 2)), // t=4: non-zero listen_queue! resets quiet
                Ok(snap(11, false, 0)), // t=5: idle again (quiet_since=5)
                Ok(snap(11, false, 0)), // t=6: quiet=1s
                Ok(snap(11, false, 0)), // t=7: quiet=2s -> DRAINED!
            ],
            snap(11, false, 0),
        );

        let out = drain_with(&mut src, &cfg, &mut clock, || false).unwrap();
        assert_eq!(out.reason, DrainReason::Drained);
        assert_eq!(out.elapsed, Duration::from_secs(7));
    }

    #[test]
    fn worker_respawn_counter_drop_resets_quiet_timer() {
        let mut clock = FakeClock::new();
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
                Ok(snap(0, false, 0)),   // t=2: worker respawned, counter reset
                Ok(snap(0, false, 0)),   // t=3: quiet_since=3
                Ok(snap(0, false, 0)),   // t=4: quiet=1s
                Ok(snap(0, false, 0)),   // t=5: quiet=2s -> DRAINED!
            ],
            snap(0, false, 0),
        );

        let out = drain_with(&mut src, &cfg, &mut clock, || false).unwrap();
        assert_eq!(out.reason, DrainReason::Drained);
        assert_eq!(out.elapsed, Duration::from_secs(5));
    }

    #[test]
    fn caps_at_max_drain_under_continuous_traffic() {
        let mut clock = FakeClock::new();
        let cfg = DrainConfig {
            quiet_period: Duration::from_secs(2),
            max_drain: Duration::from_secs(5),
            poll_interval: Duration::from_secs(1),
            readiness_disable_file: None,
        };
        let responses: Vec<_> = (1..=20).map(|n| Ok(snap(n, false, 0))).collect();
        let mut src = ScriptedSource::new(responses, snap(99, true, 0));

        let out = drain_with(&mut src, &cfg, &mut clock, || false).unwrap();
        assert_eq!(out.reason, DrainReason::MaxDrainReached);
        assert_eq!(out.elapsed, Duration::from_secs(5));
    }

    #[test]
    fn tolerates_transient_poll_errors_and_recovers() {
        let mut clock = FakeClock::new();
        let cfg = DrainConfig {
            quiet_period: Duration::from_secs(2),
            max_drain: Duration::from_secs(10),
            poll_interval: Duration::from_secs(1),
            readiness_disable_file: None,
        };
        let mut src = ScriptedSource::new(
            vec![
                Ok(snap(10, false, 0)), // t=0
                Err(fake_err()),        // t=1: error resets quiet timer
                Ok(snap(10, false, 0)), // t=2: quiet_since=2
                Ok(snap(10, false, 0)), // t=3: quiet=1s
                Ok(snap(10, false, 0)), // t=4: quiet=2s -> DRAINED!
            ],
            snap(10, false, 0),
        );

        let out = drain_with(&mut src, &cfg, &mut clock, || false).unwrap();
        assert_eq!(out.reason, DrainReason::Drained);
        assert_eq!(out.poll_errors, 1);
        assert_eq!(out.elapsed, Duration::from_secs(4));
    }

    #[test]
    fn aborts_immediately_when_target_exits() {
        let mut clock = FakeClock::new();
        let cfg = DrainConfig {
            quiet_period: Duration::from_secs(3),
            max_drain: Duration::from_secs(20),
            poll_interval: Duration::from_secs(1),
            readiness_disable_file: None,
        };
        let mut src = ScriptedSource::new(vec![], snap(10, true, 0));
        let mut calls = 0;

        let out = drain_with(&mut src, &cfg, &mut clock, || {
            calls += 1;
            calls >= 3
        })
        .unwrap();
        assert_eq!(out.reason, DrainReason::Aborted);
        assert_eq!(out.elapsed, Duration::from_secs(2));
    }

    #[test]
    fn creates_readiness_disable_file_on_start() {
        let mut clock = FakeClock::new();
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
        let out = drain_with(&mut src, &cfg, &mut clock, || false).unwrap();

        assert_eq!(out.reason, DrainReason::Drained);
        assert!(disable_path.exists());
        let _ = std::fs::remove_file(&disable_path);
    }
}
