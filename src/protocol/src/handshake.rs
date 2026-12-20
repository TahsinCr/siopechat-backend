//! Handshake messages and version-range compatibility evaluation.

use serde::{Deserialize, Serialize};

use crate::types::UpdateInfo;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DaemonState {
    Starting,
    Active,
    IdleGrace,
    Sleep,
    UpdatePending,
    Draining,
    Upgrading,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientHello {
    pub protocol_version: u32,
    pub min_protocol_version: u32,
    pub max_protocol_version: u32,
    pub client_name: String,
    pub client_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_daemon_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_daemon_path: Option<String>,
}

impl ClientHello {
    pub fn new(client_name: impl Into<String>, client_version: impl Into<String>) -> Self {
        Self {
            protocol_version: crate::PROTOCOL_VERSION,
            min_protocol_version: crate::MIN_SUPPORTED_PROTOCOL,
            max_protocol_version: crate::MAX_SUPPORTED_PROTOCOL,
            client_name: client_name.into(),
            client_version: client_version.into(),
            candidate_daemon_version: None,
            candidate_daemon_path: None,
        }
    }

    pub fn with_candidate(mut self, version: impl Into<String>, path: impl Into<String>) -> Self {
        self.candidate_daemon_version = Some(version.into());
        self.candidate_daemon_path = Some(path.into());
        self
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServerHello {
    pub protocol_version: u32,
    pub daemon_version: String,
    pub daemon_pid: u32,
    pub state: DaemonState,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_notice: Option<UpdateInfo>,
    #[serde(default)]
    pub active_clients: usize,
    #[serde(default)]
    pub active_jobs: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Compatibility {
    Compatible,
    ClientTooOld {
        daemon_protocol: u32,
        client_max: u32,
    },
    DaemonTooOld {
        daemon_protocol: u32,
        client_min: u32,
    },
}

/// Evaluate whether a client's supported protocol range accepts the running daemon.
pub fn check_compatibility(hello: &ClientHello, daemon_protocol: u32) -> Compatibility {
    if daemon_protocol > hello.max_protocol_version {
        return Compatibility::ClientTooOld {
            daemon_protocol,
            client_max: hello.max_protocol_version,
        };
    }
    if daemon_protocol < hello.min_protocol_version {
        return Compatibility::DaemonTooOld {
            daemon_protocol,
            client_min: hello.min_protocol_version,
        };
    }
    Compatibility::Compatible
}

/// Return true strictly when `candidate` is a valid SemVer strictly newer than `current`.
pub fn is_newer_semver(candidate: &str, current: &str) -> bool {
    let Ok(cand) = semver::Version::parse(candidate.trim().trim_start_matches('v')) else {
        return false;
    };
    let Ok(curr) = semver::Version::parse(current.trim().trim_start_matches('v')) else {
        return false;
    };
    cand > curr
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compatibility_ranges() {
        let mut h = ClientHello::new("test", "1.0.0");
        h.min_protocol_version = 2;
        h.max_protocol_version = 3;
        assert_eq!(check_compatibility(&h, 2), Compatibility::Compatible);
        assert_eq!(check_compatibility(&h, 3), Compatibility::Compatible);
        assert_eq!(
            check_compatibility(&h, 4),
            Compatibility::ClientTooOld {
                daemon_protocol: 4,
                client_max: 3
            }
        );
        assert_eq!(
            check_compatibility(&h, 1),
            Compatibility::DaemonTooOld {
                daemon_protocol: 1,
                client_min: 2
            }
        );
    }

    #[test]
    fn forward_only_semver_check() {
        assert!(is_newer_semver("2.1.0", "2.0.0"));
        assert!(is_newer_semver("v2.0.1", "2.0.0"));
        assert!(!is_newer_semver("2.0.0", "2.0.0"));
        assert!(!is_newer_semver("1.9.9", "2.0.0"));
        assert!(!is_newer_semver("not-a-version", "2.0.0"));
    }
}
