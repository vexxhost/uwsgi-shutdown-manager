// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Unix process supervisor that intercepts `SIGTERM`/`SIGINT`, runs closed-loop
//! draining via [`uwsgi_drain`], and then forwards a single clean shutdown signal
//! to the supervised uWSGI process.

mod supervisor;

pub use supervisor::{run_supervised, ExitOutcome, SupervisorConfig, SupervisorError};
