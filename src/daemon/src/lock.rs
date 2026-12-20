//! Single-instance advisory OS file lock (`~/.siopechat/daemon.lock`).

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;

use fs2::FileExt;
use siopechat_backend::paths::set_private_file_perms;

pub struct InstanceLock {
    file: File,
}

impl InstanceLock {
    /// Attempt to acquire the exclusive daemon lock without blocking.
    /// Returns `Ok(None)` if another `siopechat-daemon` already owns it.
    pub fn try_acquire(lock_path: &Path) -> std::io::Result<Option<Self>> {
        if let Some(parent) = lock_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)?;
        set_private_file_perms(lock_path);
        match file.try_lock_exclusive() {
            Ok(()) => {
                let _ = file.set_len(0);
                let _ = writeln!(file, "{}", std::process::id());
                let _ = file.sync_all();
                Ok(Some(Self { file }))
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => Ok(None),
            Err(err) => Err(err),
        }
    }

    pub fn release(self) {
        let _ = self.file.unlock();
        drop(self);
    }
}

impl Drop for InstanceLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}
