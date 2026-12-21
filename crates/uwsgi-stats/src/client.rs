// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::unix::net::UnixStream;
use std::time::Duration;

use thiserror::Error;

use crate::{StatsEndpoint, StatsSnapshot};

/// Maximum response payload read from the stats socket (8 MiB safety cap).
const MAX_RESPONSE_BYTES: u64 = 8 * 1024 * 1024;

/// HTTP/1.0 request accepted by uWSGI `stats-http = true` and safely ignored by raw stats sockets.
const STATS_HTTP_REQUEST: &[u8] = b"GET / HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n";

/// Errors produced while querying a uWSGI stats endpoint.
#[derive(Debug, Error)]
pub enum StatsError {
    #[error("failed to connect to uWSGI stats endpoint {endpoint}: {source}")]
    Connect {
        endpoint: StatsEndpoint,
        #[source]
        source: std::io::Error,
    },
    #[error("I/O error communicating with uWSGI stats endpoint {endpoint}: {source}")]
    Io {
        endpoint: StatsEndpoint,
        #[source]
        source: std::io::Error,
    },
    #[error("uWSGI stats endpoint {endpoint} returned non-2xx HTTP status {status}")]
    HttpStatus {
        endpoint: StatsEndpoint,
        status: u16,
    },
    #[error("failed to decode uWSGI stats JSON from {endpoint}: {source}")]
    Decode {
        endpoint: StatsEndpoint,
        #[source]
        source: serde_json::Error,
    },
}

/// Synchronous client for fetching [`StatsSnapshot`] from a uWSGI stats socket.
#[derive(Debug, Clone)]
pub struct StatsClient {
    endpoint: StatsEndpoint,
    timeout: Duration,
}

impl StatsClient {
    /// Create a new client targeting `endpoint` with the given connect/read/write timeout.
    #[must_use]
    pub fn new(endpoint: StatsEndpoint, timeout: Duration) -> Self {
        Self { endpoint, timeout }
    }

    /// Return the configured endpoint.
    #[must_use]
    pub fn endpoint(&self) -> &StatsEndpoint {
        &self.endpoint
    }

    /// Fetch and decode a single [`StatsSnapshot`].
    pub fn fetch(&self) -> Result<StatsSnapshot, StatsError> {
        let raw = match &self.endpoint {
            StatsEndpoint::Tcp { .. } => self.fetch_tcp()?,
            StatsEndpoint::Unix(path) => self.fetch_unix(path)?,
        };

        let body = extract_json_body(&self.endpoint, &raw)?;
        serde_json::from_slice(body).map_err(|source| StatsError::Decode {
            endpoint: self.endpoint.clone(),
            source,
        })
    }

    fn fetch_tcp(&self) -> Result<Vec<u8>, StatsError> {
        let addrs = self
            .endpoint
            .resolve_tcp()
            .map_err(|source| StatsError::Connect {
                endpoint: self.endpoint.clone(),
                source,
            })?;

        let mut last_err = None;
        let mut connected = None;
        for addr in addrs {
            match TcpStream::connect_timeout(&addr, self.timeout) {
                Ok(stream) => {
                    connected = Some(stream);
                    break;
                }
                Err(err) => last_err = Some(err),
            }
        }

        let mut stream = connected.ok_or_else(|| StatsError::Connect {
            endpoint: self.endpoint.clone(),
            source: last_err.unwrap_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::NotConnected, "connection failed")
            }),
        })?;

        stream
            .set_read_timeout(Some(self.timeout))
            .and_then(|()| stream.set_write_timeout(Some(self.timeout)))
            .map_err(|source| StatsError::Io {
                endpoint: self.endpoint.clone(),
                source,
            })?;

        read_stats_from_stream(&self.endpoint, &mut stream)
    }

    fn fetch_unix(&self, path: &std::path::Path) -> Result<Vec<u8>, StatsError> {
        let mut stream = UnixStream::connect(path).map_err(|source| StatsError::Connect {
            endpoint: self.endpoint.clone(),
            source,
        })?;
        stream
            .set_read_timeout(Some(self.timeout))
            .and_then(|()| stream.set_write_timeout(Some(self.timeout)))
            .map_err(|source| StatsError::Io {
                endpoint: self.endpoint.clone(),
                source,
            })?;

        read_stats_from_stream(&self.endpoint, &mut stream)
    }
}

fn read_stats_from_stream<S: Read + Write>(
    endpoint: &StatsEndpoint,
    stream: &mut S,
) -> Result<Vec<u8>, StatsError> {
    // Write an HTTP/1.0 GET request for `stats-http = true`. On raw uWSGI stats sockets
    // the server immediately writes JSON and closes the socket, so a BrokenPipe / ConnectionReset
    // on write is non-fatal as long as the response bytes can still be read.
    if let Err(err) = stream.write_all(STATS_HTTP_REQUEST) {
        if !matches!(
            err.kind(),
            std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
        ) {
            return Err(StatsError::Io {
                endpoint: endpoint.clone(),
                source: err,
            });
        }
    }

    let mut buf = Vec::with_capacity(4096);
    let mut limited = stream.take(MAX_RESPONSE_BYTES);
    let mut chunk = [0u8; 4096];
    loop {
        match limited.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            // Raw (non-HTTP) uWSGI stats servers write JSON and immediately close without
            // reading our HTTP probe bytes; Linux sends RST when closing with unread rx data.
            // Treat a trailing ConnectionReset as EOF if we already received payload bytes.
            Err(err) if err.kind() == std::io::ErrorKind::ConnectionReset && !buf.is_empty() => {
                break;
            }
            Err(source) => {
                return Err(StatsError::Io {
                    endpoint: endpoint.clone(),
                    source,
                });
            }
        }
    }
    Ok(buf)
}

fn extract_json_body<'a>(endpoint: &StatsEndpoint, raw: &'a [u8]) -> Result<&'a [u8], StatsError> {
    if !raw.starts_with(b"HTTP/") {
        return Ok(raw);
    }

    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|pos| (pos, 4))
        .or_else(|| {
            raw.windows(2)
                .position(|w| w == b"\n\n")
                .map(|pos| (pos, 2))
        });

    let Some((pos, sep_len)) = header_end else {
        return Ok(raw);
    };

    let status_line = std::str::from_utf8(&raw[..pos])
        .ok()
        .and_then(|hdrs| hdrs.lines().next())
        .unwrap_or("");
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);

    if !(200..300).contains(&status_code) {
        return Err(StatsError::HttpStatus {
            endpoint: endpoint.clone(),
            status: status_code,
        });
    }

    Ok(&raw[pos + sep_len..])
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::os::unix::net::UnixListener;
    use std::thread;

    use super::*;

    const SAMPLE_JSON: &str = r#"{
        "version": "2.0.31",
        "listen_queue": 0,
        "workers": [{"id": 1, "status": "idle", "requests": 42}]
    }"#;

    #[test]
    fn fetches_stats_over_http_tcp() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let server = thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let mut req_buf = [0u8; 256];
            let _ = conn.read(&mut req_buf).unwrap();
            let resp =
                format!("HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n{SAMPLE_JSON}");
            conn.write_all(resp.as_bytes()).unwrap();
        });

        let endpoint: StatsEndpoint = format!("http://{addr}").parse().unwrap();
        let client = StatsClient::new(endpoint, Duration::from_secs(2));
        let snap = client.fetch().unwrap();
        server.join().unwrap();

        assert_eq!(snap.version, "2.0.31");
        assert_eq!(snap.total_requests(), 42);
        assert!(snap.is_idle());
    }

    #[test]
    fn fetches_raw_stats_over_tcp_without_reading_request() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let server = thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            conn.write_all(SAMPLE_JSON.as_bytes()).unwrap();
        });

        let endpoint: StatsEndpoint = addr.to_string().parse().unwrap();
        let client = StatsClient::new(endpoint, Duration::from_secs(2));
        let snap = client.fetch().unwrap();
        server.join().unwrap();

        assert_eq!(snap.total_requests(), 42);
    }

    #[test]
    fn fetches_stats_over_unix_socket() {
        let sock_path =
            std::env::temp_dir().join(format!("uwsgi-stats-test-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path).unwrap();

        let server = thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            conn.write_all(SAMPLE_JSON.as_bytes()).unwrap();
        });

        let endpoint = StatsEndpoint::Unix(sock_path.clone());
        let client = StatsClient::new(endpoint, Duration::from_secs(2));
        let snap = client.fetch().unwrap();
        server.join().unwrap();
        let _ = std::fs::remove_file(&sock_path);

        assert_eq!(snap.total_requests(), 42);
    }

    #[test]
    fn reports_non_2xx_http_status() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let server = thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let mut req_buf = [0u8; 256];
            let _ = conn.read(&mut req_buf);
            conn.write_all(b"HTTP/1.0 503 Service Unavailable\r\n\r\nbusy")
                .unwrap();
        });

        let endpoint: StatsEndpoint = addr.to_string().parse().unwrap();
        let client = StatsClient::new(endpoint, Duration::from_secs(2));
        let err = client.fetch().unwrap_err();
        server.join().unwrap();

        assert!(matches!(err, StatsError::HttpStatus { status: 503, .. }));
    }

    #[test]
    fn reports_malformed_json() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let server = thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            conn.write_all(b"{not-json").unwrap();
        });

        let endpoint: StatsEndpoint = addr.to_string().parse().unwrap();
        let client = StatsClient::new(endpoint, Duration::from_secs(2));
        let err = client.fetch().unwrap_err();
        server.join().unwrap();

        assert!(matches!(err, StatsError::Decode { .. }));
    }
}
