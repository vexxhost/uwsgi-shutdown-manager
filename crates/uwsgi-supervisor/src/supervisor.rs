// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::ffi::OsString;
use std::os::unix::process::ExitStatusExt;
use std::process::ExitStatus;
use std::time::Duration;

use nix::sys::signal::{self, Signal};
use nix::sys::wait::{waitpid, WaitPidFlag, WaitStatus};
use nix::unistd::Pid;
use thiserror::Error;
use tokio::process::{Child, Command};
use tokio::signal::unix::{signal as unix_signal, Signal as UnixSignal, SignalKind};
use tracing::{debug, info};
use uwsgi_drain::{drain, DrainConfig, Outcome as DrainOutcome};
use uwsgi_stats_client::{Client, Endpoint};

/// Errors produced by [`run`].
#[derive(Debug, Error)]
pub enum Error {
    #[error("supervised command must not be empty")]
    EmptyCommand,
    #[error("invalid drain configuration: {0}")]
    InvalidDrainConfig(#[from] uwsgi_drain::ConfigError),
    #[error("failed to initialize stats client: {0}")]
    StatsClient(#[from] uwsgi_stats_client::Error),
    #[error("drain failed: {0}")]
    Drain(#[from] uwsgi_drain::Error),
    #[error("failed to register Unix signal handler: {0}")]
    SignalSetup(#[source] std::io::Error),
    #[error("failed to spawn supervised command {program:?}: {source}")]
    Spawn {
        program: OsString,
        #[source]
        source: std::io::Error,
    },
    #[error("child PID {pid} is out of range for POSIX pid_t")]
    InvalidPid { pid: u32 },
    #[error("failed waiting for supervised child process: {0}")]
    Wait(#[source] std::io::Error),
}

/// Configuration for supervising a uWSGI child process.
#[derive(Debug, Clone)]
pub struct Config {
    /// Executable and arguments to run (e.g. `["uwsgi", "--ini", "/etc/nova/nova-api-uwsgi.ini"]`).
    pub command: Vec<OsString>,
    /// uWSGI stats endpoint polled during graceful drain.
    pub stats_endpoint: Endpoint,
    /// Per-poll timeout when querying the stats endpoint.
    pub stats_timeout: Duration,
    /// Drain timing & readiness-disable configuration.
    pub drain: DrainConfig,
    /// Signal delivered to the child once drain finishes (defaults to `SIGTERM`).
    pub shutdown_signal: Signal,
}

/// Final exit result of [`run`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExitOutcome {
    /// Exit code suitable for returning from `main` (POSIX convention: `128 + signal` if signaled).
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

struct SignalSet {
    term: UnixSignal,
    int: UnixSignal,
    quit: UnixSignal,
    hup: UnixSignal,
    usr1: UnixSignal,
    usr2: UnixSignal,
}

impl SignalSet {
    fn register() -> Result<Self, Error> {
        Ok(Self {
            term: unix_signal(SignalKind::terminate()).map_err(Error::SignalSetup)?,
            int: unix_signal(SignalKind::interrupt()).map_err(Error::SignalSetup)?,
            quit: unix_signal(SignalKind::quit()).map_err(Error::SignalSetup)?,
            hup: unix_signal(SignalKind::hangup()).map_err(Error::SignalSetup)?,
            usr1: unix_signal(SignalKind::user_defined1()).map_err(Error::SignalSetup)?,
            usr2: unix_signal(SignalKind::user_defined2()).map_err(Error::SignalSetup)?,
        })
    }
}

/// Spawn and supervise the configured uWSGI command until exit.
///
/// # Errors
///
/// Returns an [`Error`] if configuration validation, signal setup, stats client
/// construction, child spawning, draining, or waiting fails.
pub async fn run(config: &Config) -> Result<ExitOutcome, Error> {
    let (program, args) = config.command.split_first().ok_or(Error::EmptyCommand)?;
    config.drain.validate()?;
    let mut stats_client = Client::new(config.stats_endpoint.clone(), config.stats_timeout)?;
    let mut signals = SignalSet::register()?;

    let mut child = Command::new(program)
        .args(args)
        .spawn()
        .map_err(|source| Error::Spawn {
            program: program.clone(),
            source,
        })?;

    let raw_pid = child.id().ok_or(Error::InvalidPid { pid: 0 })?;
    let pid_i32 = i32::try_from(raw_pid).map_err(|_| Error::InvalidPid { pid: raw_pid })?;
    let child_pid = Pid::from_raw(pid_i32);
    let is_pid_1 = std::process::id() == 1;

    info!(
        pid = raw_pid,
        program = %program.to_string_lossy(),
        stats = %config.stats_endpoint,
        is_pid_1,
        "started supervised uWSGI process"
    );

    let trigger = match wait_for_termination_or_exit(&mut child, child_pid, &mut signals).await? {
        WaitResult::Exited(status) => {
            if is_pid_1 {
                reap_orphans();
            }
            let outcome = ExitOutcome::from_status(status, None);
            info!(
                exit_code = outcome.exit_code,
                "supervised process exited before termination signal"
            );
            return Ok(outcome);
        }
        WaitResult::Terminated(sig) => sig,
    };

    drain_and_shutdown(
        config,
        &mut child,
        child_pid,
        is_pid_1,
        &mut signals,
        &mut stats_client,
        trigger,
    )
    .await
}

enum WaitResult {
    Exited(ExitStatus),
    Terminated(Signal),
}

async fn wait_for_termination_or_exit(
    child: &mut Child,
    child_pid: Pid,
    signals: &mut SignalSet,
) -> Result<WaitResult, Error> {
    loop {
        tokio::select! {
            status = child.wait() => {
                return Ok(WaitResult::Exited(status.map_err(Error::Wait)?));
            }
            _ = signals.hup.recv() => {
                debug!(pid = child_pid.as_raw(), "forwarding SIGHUP to child");
                let _ = signal::kill(child_pid, Signal::SIGHUP);
            }
            _ = signals.usr1.recv() => {
                debug!(pid = child_pid.as_raw(), "forwarding SIGUSR1 to child");
                let _ = signal::kill(child_pid, Signal::SIGUSR1);
            }
            _ = signals.usr2.recv() => {
                debug!(pid = child_pid.as_raw(), "forwarding SIGUSR2 to child");
                let _ = signal::kill(child_pid, Signal::SIGUSR2);
            }
            _ = signals.term.recv() => {
                info!(signal = "SIGTERM", pid = child_pid.as_raw(), "received termination signal; starting graceful drain");
                return Ok(WaitResult::Terminated(Signal::SIGTERM));
            }
            _ = signals.int.recv() => {
                info!(signal = "SIGINT", pid = child_pid.as_raw(), "received termination signal; starting graceful drain");
                return Ok(WaitResult::Terminated(Signal::SIGINT));
            }
            _ = signals.quit.recv() => {
                info!(signal = "SIGQUIT", pid = child_pid.as_raw(), "received termination signal; starting graceful drain");
                return Ok(WaitResult::Terminated(Signal::SIGQUIT));
            }
        }
    }
}

async fn drain_and_shutdown(
    config: &Config,
    child: &mut Child,
    child_pid: Pid,
    is_pid_1: bool,
    signals: &mut SignalSet,
    stats_client: &mut Client,
    trigger: Signal,
) -> Result<ExitOutcome, Error> {
    let drain_fut = drain(stats_client, &config.drain);
    tokio::pin!(drain_fut);

    let drain_outcome = loop {
        tokio::select! {
            res = &mut drain_fut => break res?,
            status = child.wait() => {
                let status = status.map_err(Error::Wait)?;
                if is_pid_1 {
                    reap_orphans();
                }
                let outcome = ExitOutcome::from_status(status, None);
                info!(exit_code = outcome.exit_code, "supervised process exited during drain");
                return Ok(outcome);
            }
            _ = signals.term.recv() => {
                debug!("ignoring duplicate SIGTERM during active drain");
            }
            _ = signals.int.recv() => {
                debug!("ignoring duplicate SIGINT during active drain");
            }
            _ = signals.quit.recv() => {
                debug!("ignoring duplicate SIGQUIT during active drain");
            }
            _ = signals.hup.recv() => {
                let _ = signal::kill(child_pid, Signal::SIGHUP);
            }
            _ = signals.usr1.recv() => {
                let _ = signal::kill(child_pid, Signal::SIGUSR1);
            }
            _ = signals.usr2.recv() => {
                let _ = signal::kill(child_pid, Signal::SIGUSR2);
            }
        }
    };

    let forward_sig = if trigger == Signal::SIGQUIT {
        Signal::SIGQUIT
    } else {
        config.shutdown_signal
    };

    info!(
        signal = %forward_sig,
        pid = child_pid.as_raw(),
        drain_reason = ?drain_outcome.reason,
        drain_elapsed_ms = drain_outcome.elapsed.as_millis(),
        "forwarding clean shutdown signal to uWSGI"
    );

    if let Err(err) = signal::kill(child_pid, forward_sig) {
        debug!(error = %err, "failed to signal child (may have already exited)");
    }

    let status = child.wait().await.map_err(Error::Wait)?;
    if is_pid_1 {
        reap_orphans();
    }

    let outcome = ExitOutcome::from_status(status, Some(drain_outcome));
    info!(
        exit_code = outcome.exit_code,
        "supervised uWSGI process exited"
    );
    Ok(outcome)
}

fn reap_orphans() {
    loop {
        match waitpid(Pid::from_raw(-1), Some(WaitPidFlag::WNOHANG)) {
            Ok(WaitStatus::StillAlive) | Err(_) => break,
            Ok(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rejects_empty_command() {
        let cfg = Config {
            command: vec![],
            stats_endpoint: "http://127.0.0.1:1717".parse().unwrap(),
            stats_timeout: Duration::from_secs(1),
            drain: DrainConfig::default(),
            shutdown_signal: Signal::SIGTERM,
        };
        assert!(matches!(run(&cfg).await, Err(Error::EmptyCommand)));
    }

    #[tokio::test]
    async fn propagates_child_exit_code_without_drain() {
        let cfg = Config {
            command: vec![
                OsString::from("sh"),
                OsString::from("-c"),
                OsString::from("exit 42"),
            ],
            stats_endpoint: "http://127.0.0.1:1717".parse().unwrap(),
            stats_timeout: Duration::from_secs(1),
            drain: DrainConfig::default(),
            shutdown_signal: Signal::SIGTERM,
        };
        let out = run(&cfg).await.unwrap();
        assert_eq!(out.exit_code, 42);
        assert!(out.drain_outcome.is_none());
    }
}
