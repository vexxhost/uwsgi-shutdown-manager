// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use nix::sys::signal::Signal;
use tracing::error;
use tracing_subscriber::EnvFilter;
use uwsgi_drain::{drain, DrainConfig};
use uwsgi_stats_client::{Client, Endpoint};
use uwsgi_supervisor::{run, Config as SupervisorConfig};

/// Closed-loop Kubernetes graceful shutdown manager for uWSGI.
#[derive(Debug, Parser)]
#[command(name = "uwsgi-shutdown-manager", version, about)]
struct Cli {
    /// Log level filter (e.g. error, warn, info, debug).
    #[arg(
        long,
        env = "UWSGI_SHUTDOWN_LOG_LEVEL",
        default_value = "info",
        global = true
    )]
    log_level: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Supervise uWSGI as PID 1: intercept SIGTERM, drain via the uWSGI stats server,
    /// then deliver a single clean SIGTERM to uWSGI.
    Run {
        #[command(flatten)]
        common: DrainArgs,

        /// uWSGI command and arguments to run (pass after `--`).
        #[arg(required = true, last = true)]
        child_command: Vec<OsString>,
    },

    /// Drain an already-running uWSGI instance (for Kubernetes `preStop` hooks).
    Drain {
        #[command(flatten)]
        common: DrainArgs,
    },
}

#[derive(Debug, Args)]
struct DrainArgs {
    /// uWSGI stats endpoint (e.g. `http://127.0.0.1:1717`, `tcp://127.0.0.1:1717`, `unix:///run/uwsgi/stats.sock`).
    #[arg(
        long,
        env = "UWSGI_SHUTDOWN_STATS",
        default_value = "http://127.0.0.1:1717"
    )]
    stats: Endpoint,

    /// Continuous idle window (zero new requests, zero busy workers, zero queued connections)
    /// required before shutdown proceeds.
    #[arg(
        long,
        env = "UWSGI_SHUTDOWN_QUIET",
        default_value = "3s",
        value_parser = humantime::parse_duration
    )]
    quiet: Duration,

    /// Hard upper bound on total drain time before proceeding with graceful shutdown.
    #[arg(
        long,
        env = "UWSGI_SHUTDOWN_MAX_DRAIN",
        default_value = "20s",
        value_parser = humantime::parse_duration
    )]
    max_drain: Duration,

    /// Interval between consecutive uWSGI stats polls.
    #[arg(
        long,
        env = "UWSGI_SHUTDOWN_POLL_INTERVAL",
        default_value = "250ms",
        value_parser = humantime::parse_duration
    )]
    poll_interval: Duration,

    /// Per-poll connect/read timeout for the uWSGI stats endpoint.
    #[arg(
        long,
        env = "UWSGI_SHUTDOWN_STATS_TIMEOUT",
        default_value = "1s",
        value_parser = humantime::parse_duration
    )]
    stats_timeout: Duration,

    /// Optional file path to create when draining begins (e.g. `/tmp/healthcheck_disable`).
    #[arg(long, env = "UWSGI_SHUTDOWN_READINESS_DISABLE_FILE")]
    readiness_disable_file: Option<PathBuf>,
}

impl DrainArgs {
    fn to_drain_config(&self) -> DrainConfig {
        DrainConfig {
            quiet_period: self.quiet,
            max_drain: self.max_drain,
            poll_interval: self.poll_interval,
            readiness_disable_file: self.readiness_disable_file.clone(),
        }
    }
}

fn init_logging(level: &str) {
    let filter = EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_writer(std::io::stderr)
        .try_init();
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    init_logging(&cli.log_level);

    match cli.command {
        Commands::Run {
            common,
            child_command,
        } => {
            let cfg = SupervisorConfig {
                command: child_command,
                stats_endpoint: common.stats.clone(),
                stats_timeout: common.stats_timeout,
                drain: common.to_drain_config(),
                shutdown_signal: Signal::SIGTERM,
            };
            match run(&cfg).await {
                Ok(outcome) => exit_code_from_i32(outcome.exit_code),
                Err(err) => {
                    error!(error = %err, "uwsgi-shutdown-manager failed");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Drain { common } => {
            let mut client = match Client::new(common.stats.clone(), common.stats_timeout) {
                Ok(client) => client,
                Err(err) => {
                    error!(error = %err, "failed to initialize stats client");
                    return ExitCode::FAILURE;
                }
            };
            match drain(&mut client, &common.to_drain_config()).await {
                Ok(_) => ExitCode::SUCCESS,
                Err(err) => {
                    error!(error = %err, "uwsgi-shutdown-manager drain failed");
                    ExitCode::FAILURE
                }
            }
        }
    }
}

fn exit_code_from_i32(code: i32) -> ExitCode {
    u8::try_from(code).map_or(ExitCode::FAILURE, ExitCode::from)
}
