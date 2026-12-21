// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Closed-loop traffic-aware drain engine for uWSGI instances.
//!
//! Instead of relying on a blind fixed `sleep`, this crate polls a [`StatsSource`]
//! until no new requests arrive, no workers are busy, and the listen queue is empty
//! for a continuous `quiet_period`, bounded by `max_drain`.

mod config;
mod engine;

pub use config::{ConfigError, DrainConfig};
pub use engine::{
    drain, drain_with, Clock, DrainError, DrainOutcome, DrainReason, DrainState, StatsSource,
    SystemClock,
};
