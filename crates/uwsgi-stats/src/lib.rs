// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Client and strongly-typed schema for the uWSGI JSON stats server.
//!
//! Supports uWSGI stats servers exposed via raw TCP (`stats = 127.0.0.1:1717`),
//! HTTP (`stats-http = true`), and Unix domain sockets (`stats = /run/uwsgi/stats.sock`)
//! using only `std::net` / `std::os::unix::net`, `serde`, and `serde_json`.

mod client;
mod endpoint;
mod model;

pub use client::{StatsClient, StatsError};
pub use endpoint::{EndpointParseError, StatsEndpoint};
pub use model::{CoreStats, SocketStats, StatsSnapshot, WorkerStats};
