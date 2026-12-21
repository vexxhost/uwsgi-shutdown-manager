// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::path::PathBuf;
use std::time::Duration;

use thiserror::Error;

/// Default quiet period before concluding all upstream proxies have stopped routing traffic.
pub const DEFAULT_QUIET_PERIOD: Duration = Duration::from_secs(3);

/// Default hard cap on total drain duration.
pub const DEFAULT_MAX_DRAIN: Duration = Duration::from_secs(20);

/// Default polling interval against the uWSGI stats server.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Configuration validation errors for [`DrainConfig`].
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("poll interval must be greater than zero")]
    ZeroPollInterval,
    #[error("max drain ({max_drain:?}) must be greater than or equal to quiet period ({quiet_period:?})")]
    MaxDrainShorterThanQuiet {
        max_drain: Duration,
        quiet_period: Duration,
    },
}

/// Configuration for the closed-loop uWSGI drain engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainConfig {
    /// Continuous duration of zero new requests, zero busy workers, and zero queued
    /// connections required before drain completes.
    pub quiet_period: Duration,
    /// Hard upper bound on total drain time before yielding control to graceful shutdown.
    pub max_drain: Duration,
    /// Interval between consecutive uWSGI stats polls.
    pub poll_interval: Duration,
    /// Optional path to create on drain start (e.g. `/tmp/healthcheck_disable` for
    /// `oslo.middleware.healthcheck`'s `disable_by_file` backend).
    pub readiness_disable_file: Option<PathBuf>,
}

impl Default for DrainConfig {
    fn default() -> Self {
        Self {
            quiet_period: DEFAULT_QUIET_PERIOD,
            max_drain: DEFAULT_MAX_DRAIN,
            poll_interval: DEFAULT_POLL_INTERVAL,
            readiness_disable_file: None,
        }
    }
}

impl DrainConfig {
    /// Validate invariants between `poll_interval`, `quiet_period`, and `max_drain`.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.poll_interval.is_zero() {
            return Err(ConfigError::ZeroPollInterval);
        }
        if self.max_drain < self.quiet_period {
            return Err(ConfigError::MaxDrainShorterThanQuiet {
                max_drain: self.max_drain,
                quiet_period: self.quiet_period,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid() {
        assert!(DrainConfig::default().validate().is_ok());
    }

    #[test]
    fn rejects_zero_poll_interval() {
        let cfg = DrainConfig {
            poll_interval: Duration::ZERO,
            ..DrainConfig::default()
        };
        assert_eq!(cfg.validate(), Err(ConfigError::ZeroPollInterval));
    }

    #[test]
    fn rejects_max_drain_shorter_than_quiet_period() {
        let cfg = DrainConfig {
            quiet_period: Duration::from_secs(10),
            max_drain: Duration::from_secs(5),
            ..DrainConfig::default()
        };
        assert_eq!(
            cfg.validate(),
            Err(ConfigError::MaxDrainShorterThanQuiet {
                max_drain: Duration::from_secs(5),
                quiet_period: Duration::from_secs(10),
            })
        );
    }
}
