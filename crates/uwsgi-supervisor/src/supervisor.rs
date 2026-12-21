// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::ffi::OsString;
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command, ExitStatus};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nix::sys::signal::{self, Signal};
use nix::sys::wait::{waitpid, WaitPidFlag, WaitStatus};
use nix::unistd::Pid;
use signal_hook::consts::signal::{SIGCHLD, SIGHUP, SIGINT, SIGQUIT, SIGTERM, SIGUSR1, SIGUSR2};
use signal_hook::iterator::Signals;
use thiserror::Error;
use tracing::{debug, info};
use uwsgi_drain::{drain_with, DrainConfig, DrainError, DrainOutcome, SystemClock};
use uwsgi_stats::{StatsClient, StatsEndpoint};

/// Errors produced by [`run_supervised`].
#[derive(Debug, Error)]
pub enum SupervisorError {
    #[error("supervised command must not be empty")]
    EmptyCommand,
    #[error("invalid drain configuration: {0}")]
    InvalidDrainConfig(#[from] uwsgi_drain::ConfigError),
    #[error("drain failed: {0}")]
    Drain(#[from] DrainError),
    #[error("failed to register Unix signal handlers: {0}")]
    SignalSetup(#[source] std::io::Error),
    #[error("failed to spawn supervised command {program:?}: {source}")]
    Spawn {
        program: OsString,
        #[source]
        source: std::io::Error,
    },
    #[error("failed waiting for supervised child process: {0}")]
    Wait(#[source] std::io::Error),
}

/// Configuration for supervising a uWSGI child process.
#[derive(Debug, Clone)]
pub struct SupervisorConfig {
    /// Executable and arguments to run (e.g. `["uwsgi", "--ini", "/etc/nova/nova-api-uwsgi.ini"]`).
    pub command: Vec<OsString>,
    /// uWSGI stats endpoint polled during graceful drain.
    pub stats_endpoint: StatsEndpoint,
    /// Per-poll timeout when querying the stats endpoint.
    pub stats_timeout: Duration,
    /// Drain timing & readiness-disable configuration.
    pub drain: DrainConfig,
    /// Signal delivered to the child once drain finishes (defaults to `SIGTERM`).
    pub shutdown_signal: Signal,
}

/// Final exit result of [`run_supervised`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExitOutcome {
    /// Process exit code suitable for returning from `main` (POSIX convention: `128 + signal` if signaled).
    pub exit_code: i32,
    /// Drain summary if shutdown was initiated by a termination signal.
    pub drain_outcome: Option<DrainOutcome>,
}

impl ExitOutcome {
    fn from_status(status: ExitStatus, drain_outcome: Option<DrainOutcome>) -> Self {
        let exit_code = status
            .code()
            .or_else(|| status.signal().map(|sig| 128 + sig))
            .unwrap_or(1);
        Self {
            exit_code,
            drain_outcome,
        }
    }
}

/// Spawn and supervise the configured uWSGI command until exit.
pub fn run_supervised(config: &SupervisorConfig) -> Result<ExitOutcome, SupervisorError> {
    let (program, args) = config
        .command
        .split_first()
        .ok_or(SupervisorError::EmptyCommand)?;
    config.drain.validate()?;

    let mut signals = Signals::new([SIGTERM, SIGINT, SIGQUIT, SIGHUP, SIGUSR1, SIGUSR2, SIGCHLD])
        .map_err(SupervisorError::SignalSetup)?;
    let signals_handle = signals.handle();

    let mut child =
        Command::new(program)
            .args(args)
            .spawn()
            .map_err(|source| SupervisorError::Spawn {
                program: program.clone(),
                source,
            })?;

    #[allow(clippy::cast_possible_wrap)]
    let child_pid = Pid::from_raw(child.id() as i32);
    let is_pid_1 = std::process::id() == 1;

    info!(
        pid = child.id(),
        program = %program.to_string_lossy(),
        stats = %config.stats_endpoint,
        is_pid_1,
        "started supervised uWSGI process"
    );

    // Check whether the child already exited immediately before entering the signal loop.
    if let Some(status) = child.try_wait().map_err(SupervisorError::Wait)? {
        signals_handle.close();
        return Ok(ExitOutcome::from_status(status, None));
    }

    let mut trigger_signal: Option<i32> = None;

    for sig in signals.forever() {
        match sig {
            SIGCHLD => {
                if let Some(exit_code) = check_child_and_reap(&mut child, child_pid, is_pid_1)? {
                    signals_handle.close();
                    info!(
                        exit_code,
                        "supervised process exited before termination signal"
                    );
                    return Ok(ExitOutcome {
                        exit_code,
                        drain_outcome: None,
                    });
                }
            }
            SIGHUP | SIGUSR1 | SIGUSR2 => {
                if let Ok(nix_sig) = Signal::try_from(sig) {
                    debug!(signal = %nix_sig, pid = child.id(), "forwarding signal to child");
                    let _ = signal::kill(child_pid, nix_sig);
                }
            }
            SIGTERM | SIGINT | SIGQUIT => {
                info!(
                    signal = sig,
                    pid = child.id(),
                    "received termination signal; starting graceful drain"
                );
                trigger_signal = Some(sig);
                break;
            }
            _ => {}
        }
    }

    // Drain while ignoring duplicate SIGTERM/SIGINT on a background signal-absorber thread
    // so uWSGI never receives a premature second SIGTERM (which triggers brutal kill in uWSGI).
    drain_and_shutdown(
        config,
        &mut child,
        child_pid,
        is_pid_1,
        signals,
        &signals_handle,
        trigger_signal,
    )
}

fn drain_and_shutdown(
    config: &SupervisorConfig,
    child: &mut Child,
    child_pid: Pid,
    is_pid_1: bool,
    mut signals: Signals,
    signals_handle: &signal_hook::iterator::Handle,
    trigger_signal: Option<i32>,
) -> Result<ExitOutcome, SupervisorError> {
    let draining = Arc::new(AtomicBool::new(true));
    let draining_flag = Arc::clone(&draining);
    let absorber = std::thread::spawn(move || {
        for sig in signals.forever() {
            if !draining_flag.load(Ordering::Relaxed) {
                break;
            }
            match sig {
                SIGTERM | SIGINT | SIGQUIT => {
                    debug!(
                        signal = sig,
                        "ignoring duplicate termination signal during active drain"
                    );
                }
                SIGHUP | SIGUSR1 | SIGUSR2 => {
                    if let Ok(nix_sig) = Signal::try_from(sig) {
                        let _ = signal::kill(child_pid, nix_sig);
                    }
                }
                _ => {}
            }
        }
    });

    let mut stats_client = StatsClient::new(config.stats_endpoint.clone(), config.stats_timeout);
    let mut exited_during_drain: Option<ExitStatus> = None;

    let drain_outcome =
        drain_with(
            &mut stats_client,
            &config.drain,
            &mut SystemClock,
            || match child.try_wait() {
                Ok(Some(status)) => {
                    exited_during_drain = Some(status);
                    true
                }
                _ => false,
            },
        )?;

    draining.store(false, Ordering::Relaxed);
    signals_handle.close();
    let _ = absorber.join();

    if let Some(status) = exited_during_drain {
        return Ok(ExitOutcome::from_status(status, Some(drain_outcome)));
    }

    // Deliver exactly one clean shutdown signal to uWSGI (or SIGQUIT if SIGQUIT triggered shutdown).
    let forward_sig = if trigger_signal == Some(SIGQUIT) {
        Signal::SIGQUIT
    } else {
        config.shutdown_signal
    };

    info!(
        signal = %forward_sig,
        pid = child.id(),
        drain_reason = ?drain_outcome.reason,
        drain_elapsed_ms = drain_outcome.elapsed.as_millis(),
        "forwarding clean shutdown signal to uWSGI"
    );

    if let Err(err) = signal::kill(child_pid, forward_sig) {
        debug!(error = %err, "failed to signal child (may have already exited)");
    }

    let status = child.wait().map_err(SupervisorError::Wait)?;
    if is_pid_1 {
        let _ = reap_orphans(child_pid);
    }

    let outcome = ExitOutcome::from_status(status, Some(drain_outcome));
    info!(
        exit_code = outcome.exit_code,
        "supervised uWSGI process exited"
    );
    Ok(outcome)
}

fn check_child_and_reap(
    child: &mut Child,
    child_pid: Pid,
    is_pid_1: bool,
) -> Result<Option<i32>, SupervisorError> {
    if let Some(status) = child.try_wait().map_err(SupervisorError::Wait)? {
        let code = ExitOutcome::from_status(status, None).exit_code;
        if is_pid_1 {
            let _ = reap_orphans(child_pid);
        }
        return Ok(Some(code));
    }
    if is_pid_1 {
        return Ok(reap_orphans(child_pid));
    }
    Ok(None)
}

fn reap_orphans(child_pid: Pid) -> Option<i32> {
    let mut child_exit = None;
    loop {
        match waitpid(Pid::from_raw(-1), Some(WaitPidFlag::WNOHANG)) {
            Ok(WaitStatus::StillAlive) | Err(_) => break,
            Ok(WaitStatus::Exited(pid, code)) if pid == child_pid => {
                child_exit = Some(code);
            }
            Ok(WaitStatus::Signaled(pid, sig, _)) if pid == child_pid => {
                child_exit = Some(128 + sig as i32);
            }
            Ok(_) => {}
        }
    }
    child_exit
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_empty_command() {
        let cfg = SupervisorConfig {
            command: vec![],
            stats_endpoint: "127.0.0.1:1717".parse().unwrap(),
            stats_timeout: Duration::from_secs(1),
            drain: DrainConfig::default(),
            shutdown_signal: Signal::SIGTERM,
        };
        assert!(matches!(
            run_supervised(&cfg),
            Err(SupervisorError::EmptyCommand)
        ));
    }

    #[test]
    fn propagates_child_exit_code_without_drain() {
        let cfg = SupervisorConfig {
            command: vec![
                OsString::from("sh"),
                OsString::from("-c"),
                OsString::from("exit 42"),
            ],
            stats_endpoint: "127.0.0.1:1717".parse().unwrap(),
            stats_timeout: Duration::from_secs(1),
            drain: DrainConfig::default(),
            shutdown_signal: Signal::SIGTERM,
        };
        let out = run_supervised(&cfg).unwrap();
        assert_eq!(out.exit_code, 42);
        assert!(out.drain_outcome.is_none());
    }
}
