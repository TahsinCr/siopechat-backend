//! Forward-only, verified self-upgrade candidate validation and handoff.

use std::path::{Path, PathBuf};
use std::process::Command;

use siopechat_protocol::handshake::is_newer_semver;

#[derive(Debug, Clone)]
pub struct VerifiedCandidate {
    pub version: String,
    pub path: PathBuf,
}

/// Validate a client-hinted candidate binary before the daemon ever executes it:
/// - exists & is a regular file
/// - not world-writable (Unix)
/// - reports `--version` strictly newer than `current_version`
pub fn verify_candidate(
    claimed_version: &str,
    path_str: &str,
    current_version: &str,
) -> Option<VerifiedCandidate> {
    if !is_newer_semver(claimed_version, current_version) {
        return None;
    }
    let path = Path::new(path_str).canonicalize().ok()?;
    let meta = std::fs::metadata(&path).ok()?;
    if !meta.is_file() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o002 != 0 {
            tracing::warn!(path = %path.display(), "Ignoring world-writable upgrade candidate");
            return None;
        }
    }
    let output = Command::new(&path).arg("--version").output().ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let reported = stdout.split_whitespace().last()?.trim();
    if !is_newer_semver(reported, current_version) {
        return None;
    }
    Some(VerifiedCandidate {
        version: reported.to_owned(),
        path,
    })
}

/// Spawn the verified newer binary after releasing our lock/socket.
pub fn spawn_replacement(
    candidate: &VerifiedCandidate,
    root_arg: Option<&Path>,
    mock: bool,
) -> std::io::Result<()> {
    let mut cmd = Command::new(&candidate.path);
    if let Some(root) = root_arg {
        cmd.arg("--root").arg(root);
    }
    if mock {
        cmd.arg("--mock");
    }
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()?;
    Ok(())
}
