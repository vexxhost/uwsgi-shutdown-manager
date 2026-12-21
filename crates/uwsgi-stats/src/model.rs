// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use serde::Deserialize;

/// Snapshot returned by the uWSGI JSON stats server.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct StatsSnapshot {
    pub version: String,
    pub listen_queue: u64,
    pub listen_queue_errors: u64,
    pub load: u64,
    pub pid: u32,
    pub sockets: Vec<SocketStats>,
    pub workers: Vec<WorkerStats>,
}

/// Per-socket metrics from uWSGI stats.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct SocketStats {
    pub name: String,
    pub proto: String,
    pub queue: u64,
    pub max_queue: u64,
}

/// Per-worker metrics from uWSGI stats.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct WorkerStats {
    pub id: u32,
    pub pid: u32,
    pub accepting: u8,
    pub requests: u64,
    pub delta_requests: u64,
    pub status: String,
    pub respawn_count: u64,
    pub cores: Vec<CoreStats>,
}

/// Per-core (thread/async core) metrics inside a uWSGI worker.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct CoreStats {
    pub id: u32,
    pub requests: u64,
    pub in_request: u8,
}

impl WorkerStats {
    /// Returns `true` if this worker is actively handling a request.
    #[must_use]
    pub fn is_busy(&self) -> bool {
        self.status == "busy" || self.cores.iter().any(|core| core.in_request != 0)
    }
}

impl StatsSnapshot {
    /// Sum of completed + active requests across all uWSGI workers.
    #[must_use]
    pub fn total_requests(&self) -> u64 {
        self.workers
            .iter()
            .fold(0u64, |acc, w| acc.saturating_add(w.requests))
    }

    /// Number of workers currently busy handling a request.
    #[must_use]
    pub fn busy_workers(&self) -> usize {
        self.workers.iter().filter(|w| w.is_busy()).count()
    }

    /// Pending connection queue depth across the global listen queue and all reported sockets.
    #[must_use]
    pub fn pending_queue(&self) -> u64 {
        let max_socket_queue = self.sockets.iter().map(|s| s.queue).max().unwrap_or(0);
        self.listen_queue.max(max_socket_queue)
    }

    /// Returns `true` when no worker is busy and no connections are queued.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.busy_workers() == 0 && self.pending_queue() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Real fixture captured from OpenStack-Helm uWSGI 2.0.31 (nova-api-osapi).
    const REAL_UWSGI_2_0_31_JSON: &str = r#"{
        "version":"2.0.31",
        "listen_queue":0,
        "listen_queue_errors":0,
        "signal_queue":0,
        "load":0,
        "pid":1,
        "sockets":[
            {"name":"0.0.0.0:8774","proto":"http","queue":0,"max_queue":1024}
        ],
        "workers":[
            {"id":1,"pid":7,"accepting":1,"requests":1062,"delta_requests":1062,"status":"idle","respawn_count":1,"cores":[{"id":0,"requests":1062,"in_request":0}]},
            {"id":2,"pid":8,"accepting":1,"requests":938,"delta_requests":938,"status":"idle","respawn_count":1,"cores":[{"id":0,"requests":938,"in_request":0}]}
        ]
    }"#;

    #[test]
    fn parses_real_uwsgi_snapshot_idle() {
        let snap: StatsSnapshot = serde_json::from_str(REAL_UWSGI_2_0_31_JSON).unwrap();
        assert_eq!(snap.version, "2.0.31");
        assert_eq!(snap.total_requests(), 2000);
        assert_eq!(snap.busy_workers(), 0);
        assert_eq!(snap.pending_queue(), 0);
        assert!(snap.is_idle());
    }

    #[test]
    fn detects_busy_worker_via_status_or_core_in_request() {
        let json = r#"{
            "listen_queue": 0,
            "workers": [
                {"id": 1, "status": "busy", "requests": 10, "cores": [{"id": 0, "in_request": 0}]},
                {"id": 2, "status": "idle", "requests": 20, "cores": [{"id": 0, "in_request": 1}]}
            ]
        }"#;
        let snap: StatsSnapshot = serde_json::from_str(json).unwrap();
        assert_eq!(snap.busy_workers(), 2);
        assert!(!snap.is_idle());
    }

    #[test]
    fn detects_pending_queue_on_socket_or_global() {
        let json = r#"{
            "listen_queue": 0,
            "sockets": [{"name": "0.0.0.0:8774", "queue": 3}],
            "workers": [{"id": 1, "status": "idle", "requests": 5}]
        }"#;
        let snap: StatsSnapshot = serde_json::from_str(json).unwrap();
        assert_eq!(snap.pending_queue(), 3);
        assert!(!snap.is_idle());
    }
}
