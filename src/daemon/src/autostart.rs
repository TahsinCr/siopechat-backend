//! Cross-platform opt-in autostart registration (no admin privileges required).

use std::path::Path;

#[cfg(target_os = "linux")]
pub fn install(exe_path: &Path) -> std::io::Result<String> {
    let home = std::env::var_os("HOME")
        .map(std::path::PathBuf::from)
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "HOME not set"))?;
    let unit_dir = home.join(".config/systemd/user");
    std::fs::create_dir_all(&unit_dir)?;
    let unit_path = unit_dir.join("siopechat-daemon.service");
    let content = format!(
        "[Unit]\nDescription=SiopeChat Background Service\n\n[Service]\nExecStart=\"{}\"\nRestart=on-failure\n\n[Install]\nWantedBy=default.target\n",
        exe_path.display()
    );
    std::fs::write(&unit_path, content)?;
    let _ = std::process::Command::new("systemctl")
        .args(["--user", "enable", "siopechat-daemon.service"])
        .status();
    Ok(unit_path.to_string_lossy().into_owned())
}

#[cfg(target_os = "linux")]
pub fn uninstall() -> std::io::Result<()> {
    let _ = std::process::Command::new("systemctl")
        .args(["--user", "disable", "siopechat-daemon.service"])
        .status();
    if let Some(home) = std::env::var_os("HOME").map(std::path::PathBuf::from) {
        let unit = home.join(".config/systemd/user/siopechat-daemon.service");
        if unit.exists() {
            std::fs::remove_file(unit)?;
        }
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn xml_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

#[cfg(target_os = "macos")]
pub fn install(exe_path: &Path) -> std::io::Result<String> {
    let home = std::env::var_os("HOME")
        .map(std::path::PathBuf::from)
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "HOME not set"))?;
    let agents_dir = home.join("Library/LaunchAgents");
    std::fs::create_dir_all(&agents_dir)?;
    let plist_path = agents_dir.join("com.siopechat.daemon.plist");
    let escaped_exe = xml_escape(&exe_path.to_string_lossy());
    let content = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.siopechat.daemon</string>
  <key>ProgramArguments</key><array><string>{}</string></array>
  <key>RunAtLoad</key><true/>
</dict>
</plist>
"#,
        escaped_exe
    );
    std::fs::write(&plist_path, content)?;
    Ok(plist_path.to_string_lossy().into_owned())
}

#[cfg(target_os = "macos")]
pub fn uninstall() -> std::io::Result<()> {
    if let Some(home) = std::env::var_os("HOME").map(std::path::PathBuf::from) {
        let plist = home.join("Library/LaunchAgents/com.siopechat.daemon.plist");
        if plist.exists() {
            std::fs::remove_file(plist)?;
        }
    }
    Ok(())
}

#[cfg(target_os = "windows")]
pub fn install(exe_path: &Path) -> std::io::Result<String> {
    let val = format!("\"{}\"", exe_path.display());
    let status = std::process::Command::new("reg")
        .args([
            "add",
            r"HKCU\Software\Microsoft\Windows\CurrentVersion\Run",
            "/v",
            "SiopeChatDaemon",
            "/t",
            "REG_SZ",
            "/d",
            &val,
            "/f",
        ])
        .status()?;
    if !status.success() {
        return Err(std::io::Error::other("reg add failed"));
    }
    Ok(r"HKCU\Software\Microsoft\Windows\CurrentVersion\Run\SiopeChatDaemon".into())
}

#[cfg(target_os = "windows")]
pub fn uninstall() -> std::io::Result<()> {
    let _ = std::process::Command::new("reg")
        .args([
            "delete",
            r"HKCU\Software\Microsoft\Windows\CurrentVersion\Run",
            "/v",
            "SiopeChatDaemon",
            "/f",
        ])
        .status();
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
pub fn install(_exe_path: &Path) -> std::io::Result<String> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "autostart unsupported on this OS",
    ))
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
pub fn uninstall() -> std::io::Result<()> {
    Ok(())
}
