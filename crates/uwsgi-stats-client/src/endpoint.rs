// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use thiserror::Error;
use url::Url;

/// Error returned when parsing a uWSGI stats [`Endpoint`].
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ParseError {
    #[error("stats endpoint must not be empty")]
    Empty,
    #[error("unsupported scheme {scheme:?}; expected http://, tcp://, or unix://")]
    UnsupportedScheme { scheme: String },
    #[error("invalid URL {raw:?}: {source}")]
    InvalidUrl {
        raw: String,
        #[source]
        source: url::ParseError,
    },
    #[error("missing host or port in endpoint {raw:?}")]
    MissingHostOrPort { raw: String },
    #[error("unix socket path must not be empty")]
    EmptyUnixPath,
}

/// Address of a uWSGI stats server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Endpoint {
    /// HTTP stats server (`stats-http = true`), e.g. `http://127.0.0.1:1717`.
    Http(Url),
    /// Raw TCP stats socket (`stats = 127.0.0.1:1717` without `stats-http`), e.g. `tcp://127.0.0.1:1717`.
    Tcp(String),
    /// Raw Unix domain stats socket, e.g. `unix:///run/uwsgi/stats.sock` or `/run/uwsgi/stats.sock`.
    Unix(PathBuf),
}

impl FromStr for Endpoint {
    type Err = ParseError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(ParseError::Empty);
        }

        if let Some(rest) = trimmed.strip_prefix("unix://") {
            if rest.is_empty() {
                return Err(ParseError::EmptyUnixPath);
            }
            return Ok(Self::Unix(PathBuf::from(rest)));
        }

        if trimmed.starts_with('/') {
            return Ok(Self::Unix(PathBuf::from(trimmed)));
        }

        if !trimmed.contains("://") {
            // Treat bare `host:port` as `http://host:port` since `stats-http` is standard
            // in containerized deployments; users with raw TCP stats pass `tcp://host:port`.
            let candidate = format!("http://{trimmed}");
            return parse_http_url(&candidate, trimmed);
        }

        let parsed = Url::parse(trimmed).map_err(|source| ParseError::InvalidUrl {
            raw: trimmed.to_owned(),
            source,
        })?;

        match parsed.scheme() {
            "http" => {
                if parsed.host_str().is_none() || parsed.port_or_known_default().is_none() {
                    return Err(ParseError::MissingHostOrPort {
                        raw: trimmed.to_owned(),
                    });
                }
                Ok(Self::Http(parsed))
            }
            "tcp" => {
                let host = parsed
                    .host_str()
                    .ok_or_else(|| ParseError::MissingHostOrPort {
                        raw: trimmed.to_owned(),
                    })?;
                let port = parsed.port().ok_or_else(|| ParseError::MissingHostOrPort {
                    raw: trimmed.to_owned(),
                })?;
                if port == 0 {
                    return Err(ParseError::MissingHostOrPort {
                        raw: trimmed.to_owned(),
                    });
                }
                Ok(Self::Tcp(format!("{host}:{port}")))
            }
            other => Err(ParseError::UnsupportedScheme {
                scheme: other.to_owned(),
            }),
        }
    }
}

fn parse_http_url(candidate: &str, raw: &str) -> Result<Endpoint, ParseError> {
    let parsed = Url::parse(candidate).map_err(|source| ParseError::InvalidUrl {
        raw: raw.to_owned(),
        source,
    })?;
    if parsed.host_str().is_none() || parsed.port().is_none() {
        return Err(ParseError::MissingHostOrPort {
            raw: raw.to_owned(),
        });
    }
    Ok(Endpoint::Http(parsed))
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http(url) => write!(f, "{url}"),
            Self::Tcp(addr) => write!(f, "tcp://{addr}"),
            Self::Unix(path) => write!(f, "unix://{}", path.display()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_http_endpoints() {
        assert_eq!(
            "http://127.0.0.1:1717".parse::<Endpoint>().unwrap(),
            Endpoint::Http(Url::parse("http://127.0.0.1:1717").unwrap())
        );
        assert_eq!(
            "127.0.0.1:1717".parse::<Endpoint>().unwrap(),
            Endpoint::Http(Url::parse("http://127.0.0.1:1717").unwrap())
        );
        assert_eq!(
            "[::1]:1717".parse::<Endpoint>().unwrap(),
            Endpoint::Http(Url::parse("http://[::1]:1717").unwrap())
        );
    }

    #[test]
    fn parses_raw_tcp_and_unix_endpoints() {
        assert_eq!(
            "tcp://127.0.0.1:1717".parse::<Endpoint>().unwrap(),
            Endpoint::Tcp("127.0.0.1:1717".into())
        );
        assert_eq!(
            "unix:///run/uwsgi/stats.sock".parse::<Endpoint>().unwrap(),
            Endpoint::Unix(PathBuf::from("/run/uwsgi/stats.sock"))
        );
        assert_eq!(
            "/tmp/stats.sock".parse::<Endpoint>().unwrap(),
            Endpoint::Unix(PathBuf::from("/tmp/stats.sock"))
        );
    }

    #[test]
    fn rejects_invalid_endpoints() {
        assert_eq!("".parse::<Endpoint>(), Err(ParseError::Empty));
        assert!(matches!(
            "https://127.0.0.1:1717".parse::<Endpoint>(),
            Err(ParseError::UnsupportedScheme { .. })
        ));
        assert!(matches!(
            "tcp://127.0.0.1".parse::<Endpoint>(),
            Err(ParseError::MissingHostOrPort { .. })
        ));
        assert!(matches!(
            "127.0.0.1".parse::<Endpoint>(),
            Err(ParseError::MissingHostOrPort { .. })
        ));
        assert_eq!(
            "unix://".parse::<Endpoint>(),
            Err(ParseError::EmptyUnixPath)
        );
    }
}
