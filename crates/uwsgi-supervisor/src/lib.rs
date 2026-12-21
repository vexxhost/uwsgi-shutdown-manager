// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Async Unix process supervisor built on `tokio::process` and `tokio::signal::unix`.
//!
//! Intercepts `SIGTERM`/`SIGINT`/`SIGQUIT`, runs closed-loop draining via [`uwsgi_drain`]
//! while absorbing duplicate termination signals, and forwards one clean shutdown signal
//! to the supervised uWSGI child process.

mod supervisor;

pub use supervisor::{run, Config, Error, ExitOutcome};
