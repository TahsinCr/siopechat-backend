//! `siopechat-daemon` — single-instance, zero-port, ultra-light background service.

mod autostart;
mod legacy_migrate;
mod lifecycle;
mod lock;
mod router;
mod upgrade;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use siopechat_backend::concurrency::now_unix;
#[cfg(unix)]
use siopechat_backend::paths::set_private_file_perms;
use siopechat_backend::paths::AppPaths;
use siopechat_backend::provider::{extract_browser_cookies, login_interactive_desktop};
use siopechat_backend::SiopeEngine;
use siopechat_protocol::{DaemonState, VERSION};
use tokio::sync::Notify;

use crate::lifecycle::Lifecycle;
use crate::lock::InstanceLock;
use crate::router::handle_connection;
use crate::upgrade::spawn_replacement;

struct CliArgs {
    command: String,
    root: Option<PathBuf>,
    mock: bool,
    provider: Option<String>,
    browser: Option<String>,
    profile_id: Option<String>,
    login: bool,
    idle_grace_override: Option<u64>,
}

fn parse_args() -> CliArgs {
    let mut args = std::env::args().skip(1);
    let mut out = CliArgs {
        command: "serve".into(),
        root: None,
        mock: false,
        provider: None,
        browser: None,
        profile_id: None,
        login: false,
        idle_grace_override: None,
    };
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--version" | "-V" => out.command = "version".into(),
            "--help" | "-h" => out.command = "help".into(),
            "--root" => out.root = args.next().map(PathBuf::from),
            "--mock" => out.mock = true,
            "--provider" => out.provider = args.next(),
            "--browser" => out.browser = args.next(),
            "--profile" => out.profile_id = args.next(),
            "--login" => out.login = true,
            "--idle-grace" => {
                out.idle_grace_override = args.next().and_then(|v| v.parse::<u64>().ok());
            }
            "serve" | "auth-extract" | "service-install" | "service-uninstall" => {
                out.command = arg;
            }
            _ => {}
        }
    }
    out
}

fn main() {
    let args = parse_args();
    match args.command.as_str() {
        "version" => {
            println!("siopechat-daemon {VERSION}");
            return;
        }
        "help" => {
            println!(
                "siopechat-daemon {VERSION}\n\
                 Commands:\n\
                   serve               Run background service (default)\n\
                   auth-extract        One-shot local browser cookie extraction / CDP login\n\
                   service-install     Register user-level autostart\n\
                   service-uninstall   Remove user-level autostart\n\
                 Options:\n\
                   --root <DIR>        Override SiopeChat home directory\n\
                   --mock              Use offline mock provider (for tests)\n\
                   --idle-grace <SEC>  Override idle shutdown/sleep delay\n\
                   --version           Print daemon version"
            );
            return;
        }
        "service-install" => {
            let exe = std::env::current_exe().expect("current_exe");
            match autostart::install(&exe) {
                Ok(loc) => println!("{loc}"),
                Err(e) => {
                    eprintln!("service-install failed: {e}");
                    std::process::exit(1);
                }
            }
            return;
        }
        "service-uninstall" => {
            if let Err(e) = autostart::uninstall() {
                eprintln!("service-uninstall failed: {e}");
                std::process::exit(1);
            }
            return;
        }
        _ => {}
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    // Minimal RAM & context switching: single-threaded tokio reactor + 1 SQLite thread + 1 C99 reactor.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("Failed building tokio current_thread runtime");

    if args.command == "auth-extract" {
        let code = rt.block_on(run_auth_extract(args));
        std::process::exit(code);
    }

    rt.block_on(run_serve(args));
}

async fn run_auth_extract(args: CliArgs) -> i32 {
    let Some(provider) = args.provider.as_deref() else {
        eprintln!("--provider is required for auth-extract");
        return 2;
    };
    let res = if args.login {
        login_interactive_desktop(
            provider,
            args.browser.as_deref(),
            args.profile_id.as_deref(),
            120_000,
        )
        .await
    } else {
        extract_browser_cookies(
            provider,
            args.browser.as_deref(),
            args.profile_id.as_deref(),
        )
        .await
    };
    match res {
        Ok(cookies) => {
            println!(
                "{}",
                serde_json::to_string(&cookies).unwrap_or_else(|_| "[]".into())
            );
            0
        }
        Err(err) => {
            eprintln!("{}", serde_json::to_string(&err).unwrap_or(err.message));
            1
        }
    }
}

async fn run_serve(args: CliArgs) {
    let paths = AppPaths::resolve(args.root.as_deref());
    if let Err(e) = paths.ensure() {
        tracing::error!(error = %e, "Failed ensuring app directories");
        std::process::exit(1);
    }

    let lock = match InstanceLock::try_acquire(&paths.lock_path) {
        Ok(Some(l)) => l,
        Ok(None) => {
            // Another daemon instance already owns this home directory. Exit cleanly.
            return;
        }
        Err(e) => {
            tracing::error!(error = %e, "Failed acquiring daemon lock");
            std::process::exit(1);
        }
    };
    let _ = legacy_migrate::run_once(&paths);

    let engine = if args.mock {
        SiopeEngine::open_mock(args.root.as_deref()).await
    } else {
        SiopeEngine::open(args.root.as_deref()).await
    };
    let engine = match engine {
        Ok(e) => e,
        Err(err) => {
            tracing::error!(error = %err, "Failed opening SiopeEngine");
            std::process::exit(1);
        }
    };
    if !args.mock {
        let _ = legacy_migrate::migrate_sessions_once(&engine).await;
    }

    let lifecycle = Lifecycle::new(engine.events.clone());
    lifecycle.set_state(DaemonState::Active).await;

    let shutdown = Arc::new(Notify::new());
    let shutdown_sig = Arc::clone(&shutdown);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        shutdown_sig.notify_waiters();
    });

    // Zero-polling scheduler task (wakes only at the exact next_due_at_utc or on Notify).
    let sched_engine = Arc::clone(&engine);
    let sched_shutdown = Arc::clone(&shutdown);
    let sched_lc = Arc::clone(&lifecycle);
    let sched_task = tokio::spawn(async move {
        let wake = sched_engine.scheduler.wake_handle();
        loop {
            let now = now_unix();
            if let Ok(due) = sched_engine.scheduler.claim_due(now).await {
                if !due.is_empty() && sched_lc.state().await == DaemonState::Sleep {
                    sched_lc.set_state(DaemonState::Active).await;
                }
                for (rec, delayed) in due {
                    let mut fire_status = if delayed {
                        "fired_delayed".to_owned()
                    } else {
                        "fired".to_owned()
                    };
                    if let (Some(acc), Some(prompt)) = (
                        rec.account_key.clone(),
                        (!rec.prompt.trim().is_empty()).then_some(rec.prompt.clone()),
                    ) {
                        let is_temp = rec.chat_id.as_deref() == Some("__temp__");
                        let was_new = rec.chat_id.is_none();
                        let target_chat = match rec.chat_id.as_deref() {
                            Some("__temp__") => sched_engine
                                .chats
                                .create(&acc, Some(&rec.name), None, true)
                                .await
                                .map(|c| c.id),
                            Some(cid) => Ok(cid.to_owned()),
                            None => sched_engine
                                .chats
                                .create(&acc, Some(&rec.name), None, false)
                                .await
                                .map(|c| c.id),
                        };
                        match target_chat {
                            Ok(cid) => {
                                if was_new && !is_temp {
                                    let _ = sched_engine
                                        .scheduler
                                        .update_full(
                                            &rec.id,
                                            None,
                                            None,
                                            None,
                                            None,
                                            None,
                                            None,
                                            None,
                                            Some(Some(cid.clone())),
                                            None,
                                            None,
                                            None,
                                            None,
                                        )
                                        .await;
                                }
                                let send = sched_engine
                                    .messages
                                    .start_send(
                                        cid.clone(),
                                        prompt,
                                        rec.model.clone(),
                                        rec.effort.clone(),
                                        None,
                                        None,
                                        None,
                                        Vec::new(),
                                        None,
                                    )
                                    .await;
                                match send {
                                    Ok((_, mut rx)) if is_temp => {
                                        let chats = Arc::clone(&sched_engine.chats);
                                        tokio::spawn(async move {
                                            loop {
                                                match rx.recv().await {
                                                    Ok(chunk) if chunk.done => break,
                                                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                                                    _ => continue,
                                                }
                                            }
                                            chats.release_temporary(&cid).await;
                                        });
                                    }
                                    Err(err) => {
                                        if is_temp {
                                            sched_engine.chats.release_temporary(&cid).await;
                                        }
                                        fire_status = format!("failed: {}", err.message);
                                    }
                                    _ => {}
                                }
                            }
                            Err(err) => {
                                fire_status = format!("failed: {}", err.message);
                            }
                        }
                    }
                    let _ = sched_engine
                        .scheduler
                        .record_status(&rec.id, &fire_status)
                        .await;
                    sched_lc.wake();
                }
            }

            let next_due = sched_engine.scheduler.next_due_at().await.ok().flatten();
            let sleep_dur = next_due.map(|ts| {
                let delta = (ts - now_unix()).max(0.0);
                Duration::from_secs_f64(delta.min(86_400.0))
            });
            match sleep_dur {
                Some(dur) => {
                    tokio::select! {
                        _ = tokio::time::sleep(dur) => {}
                        _ = wake.notified() => {}
                        _ = sched_shutdown.notified() => break,
                    }
                }
                None => {
                    tokio::select! {
                        _ = wake.notified() => {}
                        _ = sched_shutdown.notified() => break,
                    }
                }
            }
        }
    });

    // Accept loop (Unix Domain Socket on POSIX, Named Pipe on Windows).
    let accept_engine = Arc::clone(&engine);
    let accept_lc = Arc::clone(&lifecycle);
    let accept_shutdown = Arc::clone(&shutdown);
    #[cfg(unix)]
    let sock_path = paths.socket_path.clone();
    #[cfg(windows)]
    let pipe_name = paths.windows_pipe_name();
    let accept_task = tokio::spawn(async move {
        #[cfg(unix)]
        {
            if sock_path.exists() {
                let _ = std::fs::remove_file(&sock_path);
            }
            let listener = match tokio::net::UnixListener::bind(&sock_path) {
                Ok(l) => l,
                Err(e) => {
                    tracing::error!(error = %e, path = %sock_path.display(), "UDS bind failed");
                    accept_shutdown.notify_waiters();
                    return;
                }
            };
            set_private_file_perms(&sock_path);
            loop {
                tokio::select! {
                    res = listener.accept() => {
                        match res {
                            Ok((stream, _)) => {
                                let e = Arc::clone(&accept_engine);
                                let lc = Arc::clone(&accept_lc);
                                tokio::spawn(handle_connection(stream, e, lc));
                            }
                            Err(err) => {
                                tracing::warn!(error = %err, "UDS accept error");
                            }
                        }
                    }
                    _ = accept_shutdown.notified() => break,
                }
            }
            let _ = std::fs::remove_file(&sock_path);
        }
        #[cfg(windows)]
        {
            use tokio::net::windows::named_pipe::ServerOptions;
            let mut first = true;
            loop {
                let server = match ServerOptions::new()
                    .first_pipe_instance(first)
                    .reject_remote_clients(true)
                    .create(&pipe_name)
                {
                    Ok(s) => s,
                    Err(e) => {
                        tracing::error!(error = %e, pipe = %pipe_name, "Named pipe bind failed");
                        accept_shutdown.notify_waiters();
                        return;
                    }
                };
                first = false;
                tokio::select! {
                    res = server.connect() => {
                        if res.is_ok() {
                            let e = Arc::clone(&accept_engine);
                            let lc = Arc::clone(&accept_lc);
                            tokio::spawn(handle_connection(server, e, lc));
                        }
                    }
                    _ = accept_shutdown.notified() => break,
                }
            }
        }
    });

    // Lifecycle supervisor: handles IdleGrace -> Sleep/Exit and forward-only self-upgrade handoff.
    let mut replacement = None;
    loop {
        let clients = lifecycle.client_count();
        let jobs = engine.active_jobs().await;

        if lifecycle.has_pending_upgrade().await && jobs == 0 && !lifecycle.has_pending_requests() {
            replacement = lifecycle.take_pending_upgrade().await;
            lifecycle.set_state(DaemonState::Upgrading).await;
            shutdown.notify_waiters();
            break;
        }

        if clients == 0 && jobs == 0 {
            if engine.active_jobs().await == 0 && lifecycle.enter_idle_grace_if_idle().await {
                let idle_grace = Duration::from_secs(
                    args.idle_grace_override
                        .unwrap_or(engine.settings.get().await.daemon_idle_grace_seconds)
                        .max(1),
                );
                let notified = lifecycle.notified();
                tokio::select! {
                    _ = tokio::time::sleep(idle_grace) => {
                        if lifecycle.client_count() == 0 && engine.active_jobs().await == 0 {
                            if engine.scheduler.has_enabled().await.unwrap_or(false) {
                                tracing::info!("Entering low-memory Sleep mode");
                                engine.suspend().await;
                                lifecycle.set_state(DaemonState::Sleep).await;
                            } else {
                                tracing::info!("Idle with no schedules; exiting cleanly");
                                shutdown.notify_waiters();
                                break;
                            }
                        }
                    }
                    _ = notified => continue,
                    _ = shutdown.notified() => break,
                }
            } else {
                tokio::select! {
                    _ = lifecycle.notified() => continue,
                    _ = shutdown.notified() => break,
                }
            }
        } else {
            tokio::select! {
                _ = lifecycle.notified() => continue,
                _ = tokio::time::sleep(Duration::from_secs(2)) => continue,
                _ = shutdown.notified() => break,
            }
        }
    }

    let _ = accept_task.await;
    let _ = sched_task.await;
    engine.shutdown().await;
    #[cfg(unix)]
    {
        let _ = std::fs::remove_file(&paths.socket_path);
    }
    lock.release();

    if let Some(cand) = replacement {
        let _ = spawn_replacement(&cand, args.root.as_deref(), args.mock);
    }
}
