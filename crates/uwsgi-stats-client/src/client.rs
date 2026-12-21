// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::path::Path;
use std::time::Duration;

use thiserror::Error;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpStream, UnixStream};
use tokio::time::timeout;
use uwsgi_stats_protocol::Snapshot;

use crate::Endpoint;

/// Maximum response payload read from raw TCP/Unix stats sockets (8 MiB safety cap).
const MAX_RAW_RESPONSE_BYTES: u64 = 8 * 1024 * 1024;

/// Errors returned while querying a uWSGI stats endpoint.
#[derive(Debug, Error)]
pub enum Error {
    #[error("failed to initialize HTTP client: {0}")]
    HttpClientInit(#[source] reqwest::Error),
    #[error("HTTP request to {endpoint} failed: {source}")]
    Http {
        endpoint: Endpoint,
        #[source]
        source: reqwest::Error,
    },
    #[error("HTTP stats endpoint {endpoint} returned status {status}")]
    HttpStatus {
        endpoint: Endpoint,
        status: reqwest::StatusCode,
    },
    #[error("timed out after {timeout:?} querying {endpoint}")]
    Timeout {
        endpoint: Endpoint,
        timeout: Duration,
    },
    #[error("I/O error querying {endpoint}: {source}")]
    Io {
        endpoint: Endpoint,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to decode uWSGI stats JSON from {endpoint}: {source}")]
    Decode {
        endpoint: Endpoint,
        #[source]
        source: serde_json::Error,
    },
}

/// Async client for fetching uWSGI [`Snapshot`]s over HTTP, raw TCP, or Unix sockets.
#[derive(Debug, Clone)]
pub struct Client {
    endpoint: Endpoint,
    timeout: Duration,
    http: reqwest::Client,
}

impl Client {
    /// Create a new client targeting `endpoint` with per-request `timeout`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::HttpClientInit`] if the underlying `reqwest::Client` cannot be constructed.
    pub fn new(endpoint: Endpoint, timeout: Duration) -> Result<Self, Error> {
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .no_proxy()
            .pool_max_idle_per_host(0)
            .build()
            .map_err(Error::HttpClientInit)?;
        Ok(Self {
            endpoint,
            timeout,
            http,
        })
    }

    /// Return the configured stats [`Endpoint`].
    #[must_use]
    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// Fetch and deserialize the current uWSGI [`Snapshot`].
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] on connection, timeout, non-2xx HTTP status, I/O, or JSON decode failure.
    pub async fn fetch(&self) -> Result<Snapshot, Error> {
        match &self.endpoint {
            Endpoint::Http(url) => self.fetch_http(url).await,
            Endpoint::Tcp(addr) => self.fetch_tcp(addr).await,
            Endpoint::Unix(path) => self.fetch_unix(path).await,
        }
    }

    async fn fetch_http(&self, url: &url::Url) -> Result<Snapshot, Error> {
        let resp = self
            .http
            .get(url.clone())
            .send()
            .await
            .map_err(|source| Error::Http {
                endpoint: self.endpoint.clone(),
                source,
            })?;

        let status = resp.status();
        if !status.is_success() {
            return Err(Error::HttpStatus {
                endpoint: self.endpoint.clone(),
                status,
            });
        }

        let body = resp.bytes().await.map_err(|source| Error::Http {
            endpoint: self.endpoint.clone(),
            source,
        })?;
        Snapshot::from_json_slice(&body).map_err(|source| Error::Decode {
            endpoint: self.endpoint.clone(),
            source,
        })
    }

    async fn fetch_tcp(&self, addr: &str) -> Result<Snapshot, Error> {
        let bytes = timeout(self.timeout, async {
            let stream = TcpStream::connect(addr).await?;
            read_all_limited(stream).await
        })
        .await
        .map_err(|_| Error::Timeout {
            endpoint: self.endpoint.clone(),
            timeout: self.timeout,
        })?
        .map_err(|source| Error::Io {
            endpoint: self.endpoint.clone(),
            source,
        })?;

        Snapshot::from_json_slice(&bytes).map_err(|source| Error::Decode {
            endpoint: self.endpoint.clone(),
            source,
        })
    }

    async fn fetch_unix(&self, path: &Path) -> Result<Snapshot, Error> {
        let bytes = timeout(self.timeout, async {
            let stream = UnixStream::connect(path).await?;
            read_all_limited(stream).await
        })
        .await
        .map_err(|_| Error::Timeout {
            endpoint: self.endpoint.clone(),
            timeout: self.timeout,
        })?
        .map_err(|source| Error::Io {
            endpoint: self.endpoint.clone(),
            source,
        })?;

        Snapshot::from_json_slice(&bytes).map_err(|source| Error::Decode {
            endpoint: self.endpoint.clone(),
            source,
        })
    }
}

async fn read_all_limited<R: AsyncReadExt + Unpin>(reader: R) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(4096);
    reader
        .take(MAX_RAW_RESPONSE_BYTES)
        .read_to_end(&mut buf)
        .await?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, UnixListener};

    use super::*;

    const SAMPLE_JSON: &str = r#"{
        "version": "2.0.31",
        "listen_queue": 0,
        "workers": [{"id": 1, "status": "idle", "requests": 42}]
    }"#;

    #[tokio::test]
    async fn fetches_stats_over_http_with_reqwest() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut req = [0u8; 512];
            let _ = conn.read(&mut req).await.unwrap();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{SAMPLE_JSON}",
                SAMPLE_JSON.len()
            );
            conn.write_all(resp.as_bytes()).await.unwrap();
        });

        let endpoint: Endpoint = format!("http://{addr}").parse().unwrap();
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let snap = client.fetch().await.unwrap();
        server.await.unwrap();

        assert_eq!(snap.version, "2.0.31");
        assert_eq!(snap.total_requests(), 42);
        assert!(snap.is_idle());
    }

    #[tokio::test]
    async fn fetches_raw_stats_over_tcp() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            conn.write_all(SAMPLE_JSON.as_bytes()).await.unwrap();
        });

        let endpoint: Endpoint = format!("tcp://{addr}").parse().unwrap();
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let snap = client.fetch().await.unwrap();
        server.await.unwrap();

        assert_eq!(snap.total_requests(), 42);
    }

    #[tokio::test]
    async fn fetches_raw_stats_over_unix_socket() {
        let sock_path = std::env::temp_dir().join(format!(
            "uwsgi-stats-client-test-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path).unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            conn.write_all(SAMPLE_JSON.as_bytes()).await.unwrap();
        });

        let endpoint = Endpoint::Unix(sock_path.clone());
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let snap = client.fetch().await.unwrap();
        server.await.unwrap();
        let _ = std::fs::remove_file(&sock_path);

        assert_eq!(snap.total_requests(), 42);
    }

    #[tokio::test]
    async fn reports_non_2xx_http_status() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut req = [0u8; 512];
            let _ = conn.read(&mut req).await;
            conn.write_all(
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy",
            )
            .await
            .unwrap();
        });

        let endpoint: Endpoint = format!("http://{addr}").parse().unwrap();
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let err = client.fetch().await.unwrap_err();
        server.await.unwrap();

        assert!(matches!(
            err,
            Error::HttpStatus { status, .. } if status == reqwest::StatusCode::SERVICE_UNAVAILABLE
        ));
    }

    #[tokio::test]
    async fn reports_malformed_json() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            conn.write_all(b"{not-json").await.unwrap();
        });

        let endpoint: Endpoint = format!("tcp://{addr}").parse().unwrap();
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let err = client.fetch().await.unwrap_err();
        server.await.unwrap();

        assert!(matches!(err, Error::Decode { .. }));
    }
}
