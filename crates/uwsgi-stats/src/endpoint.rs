// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::str::FromStr;

use thiserror::Error;

/// Error returned when parsing a [`StatsEndpoint`] string fails.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum EndpointParseError {
    #[error("stats endpoint must not be empty")]
    Empty,
    #[error("unsupported stats endpoint scheme {scheme:?}; expected tcp://, http://, or unix://")]
    UnsupportedScheme { scheme: String },
    #[error("invalid TCP address {address:?}: expected host:port")]
    InvalidTcpAddress { address: String },
    #[error("invalid port in TCP address {address:?}")]
    InvalidPort { address: String },
    #[error("unix socket path must not be empty")]
    EmptyUnixPath,
}

/// Address of a uWSGI stats server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatsEndpoint {
    /// TCP endpoint (`host`, `port`), covering both raw stats and `stats-http`.
    Tcp { host: String, port: u16 },
    /// Unix domain socket path.
    Unix(PathBuf),
}

impl StatsEndpoint {
    /// Resolve TCP endpoint into concrete socket addresses.
    pub(crate) fn resolve_tcp(&self) -> std::io::Result<Vec<SocketAddr>> {
        match self {
            Self::Tcp { host, port } => {
                let addrs: Vec<SocketAddr> = (host.as_str(), *port).to_socket_addrs()?.collect();
                if addrs.is_empty() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AddrNotAvailable,
                        format!("no addresses resolved for {host}:{port}"),
                    ));
                }
                Ok(addrs)
            }
            Self::Unix(_) => unreachable!("resolve_tcp called on Unix endpoint"),
        }
    }
}

impl FromStr for StatsEndpoint {
    type Err = EndpointParseError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(EndpointParseError::Empty);
        }

        if let Some(rest) = trimmed.strip_prefix("unix://") {
            if rest.is_empty() {
                return Err(EndpointParseError::EmptyUnixPath);
            }
            return Ok(Self::Unix(PathBuf::from(rest)));
        }

        if trimmed.starts_with('/') {
            return Ok(Self::Unix(PathBuf::from(trimmed)));
        }

        let authority = if let Some((scheme, rest)) = trimmed.split_once("://") {
            match scheme {
                "http" | "tcp" => rest.split('/').next().unwrap_or(""),
                other => {
                    return Err(EndpointParseError::UnsupportedScheme {
                        scheme: other.to_owned(),
                    });
                }
            }
        } else {
            trimmed
        };

        parse_host_port(authority)
    }
}

fn parse_host_port(authority: &str) -> Result<StatsEndpoint, EndpointParseError> {
    if let Some(bracketed) = authority.strip_prefix('[') {
        let (host, rest) =
            bracketed
                .split_once(']')
                .ok_or_else(|| EndpointParseError::InvalidTcpAddress {
                    address: authority.to_owned(),
                })?;
        let port_str =
            rest.strip_prefix(':')
                .ok_or_else(|| EndpointParseError::InvalidTcpAddress {
                    address: authority.to_owned(),
                })?;
        let port: u16 = port_str
            .parse()
            .map_err(|_| EndpointParseError::InvalidPort {
                address: authority.to_owned(),
            })?;
        if host.is_empty() || port == 0 {
            return Err(EndpointParseError::InvalidTcpAddress {
                address: authority.to_owned(),
            });
        }
        return Ok(StatsEndpoint::Tcp {
            host: host.to_owned(),
            port,
        });
    }

    let (host, port_str) =
        authority
            .rsplit_once(':')
            .ok_or_else(|| EndpointParseError::InvalidTcpAddress {
                address: authority.to_owned(),
            })?;
    if host.is_empty() || host.contains(':') {
        return Err(EndpointParseError::InvalidTcpAddress {
            address: authority.to_owned(),
        });
    }
    let port: u16 = port_str
        .parse()
        .map_err(|_| EndpointParseError::InvalidPort {
            address: authority.to_owned(),
        })?;
    if port == 0 {
        return Err(EndpointParseError::InvalidPort {
            address: authority.to_owned(),
        });
    }
    Ok(StatsEndpoint::Tcp {
        host: host.to_owned(),
        port,
    })
}

impl fmt::Display for StatsEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp { host, port } => {
                if host.contains(':') {
                    write!(f, "[{host}]:{port}")
                } else {
                    write!(f, "{host}:{port}")
                }
            }
            Self::Unix(path) => write!(f, "unix://{}", path.display()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_tcp_and_http_endpoints() {
        assert_eq!(
            "127.0.0.1:1717".parse::<StatsEndpoint>().unwrap(),
            StatsEndpoint::Tcp {
                host: "127.0.0.1".into(),
                port: 1717,
            }
        );
        assert_eq!(
            "http://127.0.0.1:1717/".parse::<StatsEndpoint>().unwrap(),
            StatsEndpoint::Tcp {
                host: "127.0.0.1".into(),
                port: 1717,
            }
        );
        assert_eq!(
            "tcp://localhost:1717".parse::<StatsEndpoint>().unwrap(),
            StatsEndpoint::Tcp {
                host: "localhost".into(),
                port: 1717,
            }
        );
        assert_eq!(
            "[::1]:1717".parse::<StatsEndpoint>().unwrap(),
            StatsEndpoint::Tcp {
                host: "::1".into(),
                port: 1717,
            }
        );
    }

    #[test]
    fn parses_unix_endpoints() {
        assert_eq!(
            "unix:///run/uwsgi/stats.sock"
                .parse::<StatsEndpoint>()
                .unwrap(),
            StatsEndpoint::Unix(PathBuf::from("/run/uwsgi/stats.sock"))
        );
        assert_eq!(
            "/tmp/uwsgi.stats".parse::<StatsEndpoint>().unwrap(),
            StatsEndpoint::Unix(PathBuf::from("/tmp/uwsgi.stats"))
        );
    }

    #[test]
    fn rejects_invalid_endpoints() {
        assert_eq!("".parse::<StatsEndpoint>(), Err(EndpointParseError::Empty));
        assert!(matches!(
            "https://127.0.0.1:1717".parse::<StatsEndpoint>(),
            Err(EndpointParseError::UnsupportedScheme { .. })
        ));
        assert!(matches!(
            "127.0.0.1".parse::<StatsEndpoint>(),
            Err(EndpointParseError::InvalidTcpAddress { .. })
        ));
        assert!(matches!(
            "127.0.0.1:0".parse::<StatsEndpoint>(),
            Err(EndpointParseError::InvalidPort { .. })
        ));
        assert_eq!(
            "unix://".parse::<StatsEndpoint>(),
            Err(EndpointParseError::EmptyUnixPath)
        );
    }
}
