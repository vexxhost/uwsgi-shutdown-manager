// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Closed-loop traffic-aware async drain engine for uWSGI instances.
//!
//! Polls a [`StatsSource`] via Tokio's timer until zero new requests arrive,
//! zero workers are busy, and zero connections are queued for `quiet_period`,
//! bounded by `max_drain`.

mod config;
mod engine;

pub use config::{
    ConfigError, DrainConfig, DEFAULT_MAX_DRAIN, DEFAULT_POLL_INTERVAL, DEFAULT_QUIET_PERIOD,
};
pub use engine::{drain, Error, Outcome, Reason, State, StatsSource};
