// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Async client for querying a uWSGI stats server over HTTP (`reqwest`),
//! raw TCP (`tokio::net::TcpStream`), or Unix domain sockets (`tokio::net::UnixStream`).

mod client;
mod endpoint;

pub use client::{Client, Error};
pub use endpoint::{Endpoint, ParseError};
pub use uwsgi_stats_protocol::Snapshot;
