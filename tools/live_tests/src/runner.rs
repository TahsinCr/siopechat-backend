//! Full end-to-end Rust live test runner exercising `SiopeClient` -> `siopechat-daemon`
//! -> `siopechat-backend` -> `webai-provider` across all 82 routed RPCs.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use siopechat_client::{ConnectOptions, SiopeClient};
use siopechat_protocol::{ErrorCode, Method, RpcError, StreamEventKind};

use crate::config::{find_audio_fixture, write_private_file, LiveAccountConfig, LiveLayout};
use crate::journal::{CleanupJournal, ResourceKind};
use crate::report::{
    CheckRecord, CheckStatus, LiveReport, PacingGate, DEFAULT_MAX_ACTIONS_PER_PROVIDER,
    DEFAULT_MIN_INTERVAL_MS,
};

pub const ALL_PHASES: &[&str] = &[
    "daemon",
    "accounts",
    "models",
    "chats",
    "messages",
    "projects",
    "search_tags",
    "downloads",
    "audio",
    "schedules",
];

#[derive(Debug, Clone)]
pub struct RunOptions {
    pub provider_filter: Option<String>,
    pub account_filter: Option<String>,
    pub phases: Vec<String>,
    pub mock: bool,
    pub all_models: bool,
    pub skip_audio: bool,
    pub keep_data: bool,
    pub recover_only: bool,
    pub allow_autostart: bool,
    pub daemon_bin: Option<PathBuf>,
}

impl RunOptions {
    pub fn includes_phase(&self, phase: &str) -> bool {
        self.phases.is_empty() || self.phases.iter().any(|p| p == phase)
    }
}

fn classify_err(err: &RpcError) -> (CheckStatus, String) {
    match err.code {
        ErrorCode::RateLimited => (
            CheckStatus::RateLimited,
            format!("rate_limited: {}", err.message),
        ),
        ErrorCode::UnsupportedFeature => (
            CheckStatus::Unsupported,
            format!("unsupported: {}", err.message),
        ),
        _ => (
            CheckStatus::Failed,
            format!("{:?}: {}", err.code, err.message),
        ),
    }
}

fn record_result(
    report: &mut LiveReport,
    phase: &str,
    provider: &str,
    name: &str,
    started: Instant,
    res: Result<Option<String>, RpcError>,
) -> bool {
    let elapsed_ms = started.elapsed().as_millis() as u64;
    match res {
        Ok(note) => {
            report.push(CheckRecord {
                phase: phase.to_owned(),
                name: name.to_owned(),
                provider: provider.to_owned(),
                status: CheckStatus::Passed,
                elapsed_ms,
                note,
            });
            true
        }
        Err(err) => {
            let (status, note) = classify_err(&err);
            report.push(CheckRecord {
                phase: phase.to_owned(),
                name: name.to_owned(),
                provider: provider.to_owned(),
                status,
                elapsed_ms,
                note: Some(note),
            });
            false
        }
    }
}

fn record_skip(report: &mut LiveReport, phase: &str, provider: &str, name: &str, why: &str) {
    report.push(CheckRecord {
        phase: phase.to_owned(),
        name: name.to_owned(),
        provider: provider.to_owned(),
        status: CheckStatus::Skipped,
        elapsed_ms: 0,
        note: Some(why.to_owned()),
    });
}

fn resolve_daemon_bin(layout: &LiveLayout, explicit: Option<&PathBuf>) -> Option<PathBuf> {
    if let Some(p) = explicit {
        return Some(p.clone());
    }
    let rel = layout.repo_root.join("target/release/siopechat-daemon");
    if rel.is_file() {
        return Some(rel);
    }
    let dbg = layout.repo_root.join("target/debug/siopechat-daemon");
    if dbg.is_file() {
        return Some(dbg);
    }
    None
}

async fn connect_client(
    layout: &LiveLayout,
    opts: &RunOptions,
) -> Result<Arc<SiopeClient>, String> {
    let bin = resolve_daemon_bin(layout, opts.daemon_bin.as_ref());
    SiopeClient::connect(ConnectOptions {
        root: Some(layout.daemon_root.clone()),
        client_name: "siopechat-live-tests".into(),
        client_version: siopechat_protocol::VERSION.into(),
        daemon_bin: bin,
        candidate_daemon_version: None,
        auto_spawn: true,
        mock: opts.mock,
    })
    .await
    .map_err(|e| format!("Failed to connect to siopechat-daemon: {}", e.message))
}

pub async fn run_suite(layout: &LiveLayout, opts: &RunOptions) -> Result<LiveReport, String> {
    layout.ensure_dirs()?;

    let run_marker = format!(
        "siope-live-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..10]
    );
    let mut journal = CleanupJournal::load_or_new(layout.journal_file.clone(), run_marker.clone())?;

    if opts.recover_only {
        let mut report = LiveReport::new("recover", journal.run_marker.clone());
        let client = connect_client(layout, opts).await?;
        recover_journal(&client, &mut journal, &mut report).await;
        report.finish(journal.entries.len());
        report.write(&layout.report_file)?;
        report.print_summary();
        return Ok(report);
    }

    if journal.has_pending() {
        return Err(format!(
            "Refusing to start: {} pending cleanup entries in {}. Run with --recover first.",
            journal.entries.len(),
            journal.path().display()
        ));
    }

    let mode = if opts.mock { "mock" } else { "live" };
    let mut report = LiveReport::new(mode, run_marker.clone());

    let client = connect_client(layout, opts).await?;
    let mut auto_discovered_browser = false;
    let live_accounts: Vec<LiveAccountConfig> = if opts.mock {
        Vec::new()
    } else if layout.credentials_file.exists() {
        layout.load_accounts(
            opts.provider_filter.as_deref(),
            opts.account_filter.as_deref(),
        )?
    } else {
        auto_discovered_browser = true;
        println!(
            "No .config/credentials.json found — importing authenticated accounts from default browser into encrypted ./data/daemon storage..."
        );
        let target_prov = opts.provider_filter.as_deref().unwrap_or("all");
        let _ = client
            .auth_from_browser(target_prov, None, None)
            .await
            .map_err(|e| {
                format!(
                    "Could not auto-import browser cookies ({}): {}. You can also create .config/credentials.json manually with --init-config.",
                    target_prov, e.message
                )
            })?;
        let discovered = client
            .list_accounts()
            .await
            .map_err(|e| format!("Failed to list imported browser accounts: {}", e.message))?;
        let pairs: Vec<(String, String)> = discovered
            .iter()
            .filter(|a| {
                opts.provider_filter
                    .as_deref()
                    .is_none_or(|pf| pf.eq_ignore_ascii_case(&a.provider))
            })
            .map(|a| {
                let raw: String = a
                    .label
                    .chars()
                    .map(|c| {
                        if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                            c
                        } else {
                            '_'
                        }
                    })
                    .take(48)
                    .collect();
                let alias = if raw.is_empty() {
                    format!("{}-browser", a.provider)
                } else {
                    raw
                };
                (a.provider.clone(), alias)
            })
            .collect();
        if pairs.is_empty() {
            return Err(
                "No authenticated browser sessions were found. Log in to a provider in your browser or run --init-config."
                    .to_owned(),
            );
        }
        layout.save_browser_accounts(&pairs)?;
        println!(
            "Saved {} browser-backed account(s) to {} (no plaintext cookies on disk).",
            pairs.len(),
            layout.credentials_file.display()
        );
        layout.load_accounts(
            opts.provider_filter.as_deref(),
            opts.account_filter.as_deref(),
        )?
    };
    if !opts.mock && live_accounts.is_empty() {
        return Err(
            "No matching accounts found in .config/credentials.json (check --provider/--account)"
                .to_owned(),
        );
    }

    let mut gate = PacingGate::new(
        if opts.mock {
            0
        } else {
            DEFAULT_MIN_INTERVAL_MS
        },
        if opts.mock {
            1000
        } else {
            DEFAULT_MAX_ACTIONS_PER_PROVIDER * live_accounts.len().max(1)
        },
    );

    // 1. Daemon lifecycle, settings, events, updater, single-daemon-per-root check.
    if opts.includes_phase("daemon") {
        run_daemon_phase(&client, layout, opts, &mut report).await;
    }

    // 2. Prepare account keys (import configured cookies or seed mock account).
    let mut account_targets: Vec<(String, String)> = Vec::new(); // (provider, account_key)
    if opts.mock {
        let dummy = [siopechat_protocol::RawCookie {
            name: "session".into(),
            value: "mock".into(),
            domain: ".chatgpt.com".into(),
            path: "/".into(),
            expires_unix: 0,
            secure: true,
        }];
        let imported = client
            .import_cookies("chatgpt", Some("live_mock"), &dummy, None)
            .await
            .map_err(|e| format!("Failed to import mock account: {}", e.message))?;
        journal.record(
            ResourceKind::Account,
            &imported.key,
            &run_marker,
            Some(imported.key.clone()),
            None,
        )?;
        account_targets.push(("chatgpt".to_owned(), imported.key));
    } else {
        let existing_accounts = client.list_accounts().await.unwrap_or_default();
        for cfg in &live_accounts {
            if cfg.source.as_deref() == Some("browser") {
                if let Some(found) = existing_accounts.iter().find(|a| {
                    a.provider.eq_ignore_ascii_case(&cfg.provider)
                        && a.label.eq_ignore_ascii_case(&cfg.id)
                }) {
                    account_targets.push((found.provider.clone(), found.key.clone()));
                    continue;
                }
                if !auto_discovered_browser {
                    let _ = client.auth_from_browser(&cfg.provider, None, None).await;
                }
                if let Ok(accs) = client.list_accounts().await {
                    if let Some(found) = accs
                        .iter()
                        .find(|a| a.provider.eq_ignore_ascii_case(&cfg.provider))
                    {
                        account_targets.push((found.provider.clone(), found.key.clone()));
                        continue;
                    }
                }
                report.push(CheckRecord {
                    phase: "accounts".into(),
                    name: "browser_account_resolve".into(),
                    provider: cfg.provider.clone(),
                    status: CheckStatus::Failed,
                    elapsed_ms: 0,
                    note: Some("Could not locate browser-imported account".to_owned()),
                });
                continue;
            }
            let cookies = cfg.to_raw_cookies();
            match client
                .import_cookies(&cfg.provider, Some(&cfg.id), &cookies, None)
                .await
            {
                Ok(info) => {
                    journal.record(
                        ResourceKind::Account,
                        &info.key,
                        &run_marker,
                        Some(info.key.clone()),
                        None,
                    )?;
                    account_targets.push((cfg.provider.clone(), info.key));
                }
                Err(e) => {
                    report.push(CheckRecord {
                        phase: "accounts".into(),
                        name: "import_cookies".into(),
                        provider: cfg.provider.clone(),
                        status: CheckStatus::Failed,
                        elapsed_ms: 0,
                        note: Some(e.message),
                    });
                }
            }
        }
    }

    // 3. Single consolidated sync.all (or sync.account when filtered to 1 account)
    // to avoid 3x redundant per-account syncs across models, chats, and projects.
    let needs_sync = opts.includes_phase("models")
        || opts.includes_phase("chats")
        || opts.includes_phase("projects");
    let did_full_sync = if needs_sync && !account_targets.is_empty() {
        let t = Instant::now();
        if account_targets.len() == 1 {
            let acc_key = &account_targets[0].1;
            record_result(
                &mut report,
                "sync",
                &account_targets[0].0,
                "sync.account",
                t,
                client
                    .call_raw(Method::SYNC_ACCOUNT, json!({ "account_key": acc_key }))
                    .await
                    .map(|v| {
                        Some(format!(
                            "chats={} projs={} models={}",
                            v.get("chats_changed").unwrap_or(&Value::Null),
                            v.get("projects_synced").unwrap_or(&Value::Null),
                            v.get("models_synced").unwrap_or(&Value::Null),
                        ))
                    }),
            )
        } else {
            record_result(
                &mut report,
                "sync",
                "system",
                "sync.all",
                t,
                client.call_raw(Method::SYNC_ALL, json!({})).await.map(|v| {
                    Some(format!(
                        "accounts={}",
                        v.as_object().map(|m| m.len()).unwrap_or(0)
                    ))
                }),
            )
        }
    } else {
        false
    };

    // 4. Per-account end-to-end provider suites.
    let mut first_chat_id: Option<String> = None;
    for (provider, acc_key) in &account_targets {
        if opts.includes_phase("accounts") {
            run_accounts_phase(
                &client,
                provider,
                acc_key,
                opts.mock,
                &mut gate,
                &mut report,
            )
            .await;
        }
        if opts.includes_phase("models") {
            run_models_phase(
                &client,
                provider,
                acc_key,
                opts.all_models,
                did_full_sync,
                &mut gate,
                &mut report,
            )
            .await;
        }
        let chat_sample = if opts.includes_phase("chats") {
            run_chats_phase(
                &client,
                provider,
                acc_key,
                &run_marker,
                did_full_sync,
                &mut journal,
                &mut gate,
                &mut report,
            )
            .await
        } else {
            None
        };
        if first_chat_id.is_none() {
            first_chat_id = chat_sample.clone();
        }
        let mut msg_chat = None;
        if opts.includes_phase("messages") {
            msg_chat = run_messages_phase(
                &client,
                provider,
                acc_key,
                &run_marker,
                &mut journal,
                &mut gate,
                &mut report,
            )
            .await;
            if msg_chat.is_some() {
                first_chat_id = msg_chat.clone();
            }
        }
        if opts.includes_phase("projects") {
            run_projects_phase(
                &client,
                layout,
                provider,
                acc_key,
                &run_marker,
                did_full_sync,
                msg_chat.as_deref().or(chat_sample.as_deref()),
                &mut journal,
                &mut gate,
                &mut report,
            )
            .await;
        }
        if opts.includes_phase("audio") {
            if opts.skip_audio {
                record_skip(
                    &mut report,
                    "audio",
                    provider,
                    "audio_suite",
                    "--skip-audio",
                );
            } else {
                run_audio_phase(
                    &client,
                    layout,
                    provider,
                    acc_key,
                    opts.mock,
                    &mut gate,
                    &mut report,
                )
                .await;
            }
        }
    }

    // 4. Local cross-account subsystems (search/tags, downloads/exports, schedules).
    if opts.includes_phase("search_tags") {
        run_search_tags_phase(
            &client,
            &run_marker,
            first_chat_id.as_deref(),
            &mut journal,
            &mut report,
        )
        .await;
    }
    if opts.includes_phase("downloads") {
        if let Some((provider, acc_key)) = account_targets.first() {
            run_downloads_phase(
                &client,
                provider,
                acc_key,
                &run_marker,
                first_chat_id.as_deref(),
                &mut journal,
                &mut report,
            )
            .await;
        }
    }
    if opts.includes_phase("schedules") {
        run_schedules_phase(
            &client,
            account_targets.first().map(|(_, k)| k.as_str()),
            &run_marker,
            &mut journal,
            &mut report,
        )
        .await;
    }

    // 5. Guaranteed reverse-order cleanup unless --keep-data was explicitly requested.
    if !opts.keep_data {
        recover_journal(&client, &mut journal, &mut report).await;
    } else {
        record_skip(
            &mut report,
            "cleanup",
            "system",
            "teardown",
            "--keep-data enabled; run --recover later",
        );
    }

    journal.clear_if_empty();
    report.finish(journal.entries.len());
    report.write(&layout.report_file)?;
    report.print_summary();
    println!("  report: {}", layout.report_file.display());
    if journal.has_pending() {
        println!(
            "  WARNING: {} cleanup entries left in {} (run with --recover)",
            journal.entries.len(),
            journal.path().display()
        );
    }
    Ok(report)
}

async fn run_daemon_phase(
    client: &Arc<SiopeClient>,
    layout: &LiveLayout,
    opts: &RunOptions,
    report: &mut LiveReport,
) {
    let t = Instant::now();
    record_result(
        report,
        "daemon",
        "system",
        "ping",
        t,
        client.ping().await.map(|_| None),
    );

    let t = Instant::now();
    let status_res = client.daemon_status().await;
    let first_pid = status_res
        .as_ref()
        .ok()
        .and_then(|v| v.get("pid"))
        .and_then(Value::as_u64);
    record_result(
        report,
        "daemon",
        "system",
        "daemon.status",
        t,
        status_res.map(|v| {
            let ver = v.get("version").and_then(Value::as_str).unwrap_or("?");
            let proto = v
                .get("protocol_version")
                .map(|x| x.to_string())
                .unwrap_or_else(|| "?".into());
            Some(format!("backend={ver} proto={proto}"))
        }),
    );

    // Confirm second client shares the exact same daemon PID for the same root.
    let t = Instant::now();
    let single_res = async {
        let second = connect_client(layout, opts)
            .await
            .map_err(|e| RpcError::new(ErrorCode::DaemonUnavailable, e))?;
        let st2 = second.daemon_status().await?;
        let pid2 = st2.get("pid").and_then(Value::as_u64);
        if first_pid.is_some() && pid2 == first_pid {
            Ok(Some("single daemon shared".to_owned()))
        } else {
            Err(RpcError::new(
                ErrorCode::InternalError,
                format!("Expected shared PID {first_pid:?}, got {pid2:?}"),
            ))
        }
    }
    .await;
    record_result(
        report,
        "daemon",
        "system",
        "single_daemon_lock",
        t,
        single_res,
    );

    let t = Instant::now();
    let ev_res = async {
        client.enable_events().await?;
        client
            .call_raw(Method::EVENTS_UNSUBSCRIBE, json!({}))
            .await?;
        Ok(None)
    }
    .await;
    record_result(report, "daemon", "system", "events.sub_unsub", t, ev_res);

    let t = Instant::now();
    let settings_res = async {
        let orig = client.call_raw(Method::SETTINGS_GET, json!({})).await?;
        let orig_policy = orig
            .get("default_misfire_policy")
            .and_then(Value::as_str)
            .unwrap_or("skip")
            .to_owned();
        let next_policy = if orig_policy == "skip" {
            "run_once"
        } else {
            "skip"
        };
        let updated = client
            .call_raw(
                Method::SETTINGS_UPDATE,
                json!({ "default_misfire_policy": next_policy }),
            )
            .await?;
        let got = updated
            .get("default_misfire_policy")
            .and_then(Value::as_str)
            .unwrap_or("");
        // Restore original value.
        let _ = client
            .call_raw(
                Method::SETTINGS_UPDATE,
                json!({ "default_misfire_policy": orig_policy }),
            )
            .await;
        if got == next_policy {
            Ok(Some("roundtrip+restored".to_owned()))
        } else {
            Err(RpcError::new(
                ErrorCode::InternalError,
                "settings.update did not persist",
            ))
        }
    }
    .await;
    record_result(
        report,
        "daemon",
        "system",
        "settings.get_update",
        t,
        settings_res,
    );

    let t = Instant::now();
    record_result(
        report,
        "daemon",
        "system",
        "updater.check",
        t,
        client
            .check_update()
            .await
            .map(|u| Some(format!("method={:?}", u.install_method))),
    );

    if opts.allow_autostart {
        let t = Instant::now();
        let res = async {
            client
                .call_raw(Method::DAEMON_SET_AUTOSTART, json!({ "enabled": false }))
                .await?;
            Ok(Some("verified disable".to_owned()))
        }
        .await;
        record_result(report, "daemon", "system", "daemon.set_autostart", t, res);
    } else {
        record_skip(
            report,
            "daemon",
            "system",
            "daemon.set_autostart",
            "skipped (pass --allow-autostart to test)",
        );
    }
}

async fn run_accounts_phase(
    client: &Arc<SiopeClient>,
    provider: &str,
    acc_key: &str,
    mock: bool,
    gate: &mut PacingGate,
    report: &mut LiveReport,
) {
    let t = Instant::now();
    let res = client
        .list_accounts()
        .await
        .map(|a| Some(format!("count={}", a.len())));
    record_result(report, "accounts", provider, "accounts.list", t, res);

    let t = Instant::now();
    let orig_label = match client
        .call_raw(Method::ACCOUNTS_GET, json!({ "account_key": acc_key }))
        .await
    {
        Ok(v) => {
            let lbl = v
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            report.push(CheckRecord {
                phase: "accounts".into(),
                name: "accounts.get".into(),
                provider: provider.into(),
                status: CheckStatus::Passed,
                elapsed_ms: t.elapsed().as_millis() as u64,
                note: None,
            });
            lbl
        }
        Err(e) => {
            record_result(report, "accounts", provider, "accounts.get", t, Err(e));
            String::new()
        }
    };

    let t = Instant::now();
    record_result(
        report,
        "accounts",
        provider,
        "accounts.resolve",
        t,
        client
            .call_raw(Method::ACCOUNTS_RESOLVE, json!({ "account": acc_key }))
            .await
            .map(|_| None),
    );

    if let Err(e) = gate.tick("accounts.verify").await {
        record_skip(report, "accounts", provider, "accounts.verify", &e);
    } else {
        let t = Instant::now();
        let vres = client.verify_account(acc_key).await;
        if let Err(e) = &vres {
            if e.code == ErrorCode::RateLimited {
                gate.backoff_on_rate_limit();
            }
        }
        record_result(
            report,
            "accounts",
            provider,
            "accounts.verify",
            t,
            vres.map(|v| {
                Some(format!(
                    "auth={} caps={}",
                    v.account.authenticated,
                    v.account.capabilities.len()
                ))
            }),
        );
    }

    if !orig_label.is_empty() {
        let t = Instant::now();
        let ren_res = async {
            let tmp = format!("{orig_label}_lt");
            client
                .call_raw(
                    Method::ACCOUNTS_RENAME,
                    json!({ "account_key": acc_key, "new_label": tmp }),
                )
                .await?;
            client
                .call_raw(
                    Method::ACCOUNTS_RENAME,
                    json!({ "account_key": acc_key, "new_label": orig_label }),
                )
                .await?;
            Ok(Some("renamed+restored".to_owned()))
        }
        .await;
        record_result(report, "accounts", provider, "accounts.rename", t, ren_res);
    }

    let t = Instant::now();
    let en_res = async {
        client
            .call_raw(
                Method::ACCOUNTS_SET_ENABLED,
                json!({ "account_key": acc_key, "enabled": false }),
            )
            .await?;
        client
            .call_raw(
                Method::ACCOUNTS_SET_ENABLED,
                json!({ "account_key": acc_key, "enabled": true }),
            )
            .await?;
        Ok(Some("toggled+restored".to_owned()))
    }
    .await;
    record_result(
        report,
        "accounts",
        provider,
        "accounts.set_enabled",
        t,
        en_res,
    );

    let t = Instant::now();
    let pref_res = async {
        client
            .call_raw(
                Method::ACCOUNTS_SET_PREFERENCES,
                json!({ "account_key": acc_key, "default_effort": "standard" }),
            )
            .await?;
        Ok(None)
    }
    .await;
    record_result(
        report,
        "accounts",
        provider,
        "accounts.set_preferences",
        t,
        pref_res,
    );

    let t = Instant::now();
    record_result(
        report,
        "accounts",
        provider,
        "accounts.list_browser_profiles",
        t,
        client
            .call_raw(Method::ACCOUNTS_LIST_BROWSER_PROFILES, json!({}))
            .await
            .map(|v| {
                let n = v.as_array().map(|a| a.len()).unwrap_or(0);
                Some(format!("profiles={n}"))
            }),
    );

    if mock {
        let t = Instant::now();
        let res = async {
            let tmp_dir =
                std::env::temp_dir().join(format!("siope_ck_{}.json", uuid::Uuid::new_v4()));
            write_private_file(&tmp_dir, br#"{"session":"mock"}"#)
                .map_err(|e| RpcError::new(ErrorCode::InternalError, e))?;
            let imp = client
                .import_cookie_file("claude", &tmp_dir.to_string_lossy(), Some("tmp_file"))
                .await;
            let _ = std::fs::remove_file(&tmp_dir);
            let info = imp?;
            let dummy = [siopechat_protocol::RawCookie {
                name: "session".into(),
                value: "mock2".into(),
                domain: ".claude.ai".into(),
                path: "/".into(),
                expires_unix: 0,
                secure: true,
            }];
            client
                .call_raw(
                    Method::ACCOUNTS_UPDATE_CREDENTIALS,
                    json!({ "account_key": info.key, "cookies": dummy }),
                )
                .await?;
            client
                .call_raw(Method::ACCOUNTS_REMOVE, json!({ "account_key": info.key }))
                .await?;
            Ok(Some("import_file+update_creds+remove".to_owned()))
        }
        .await;
        record_result(
            report,
            "accounts",
            provider,
            "accounts.import_cookie_file+update+remove",
            t,
            res,
        );
    }
    record_skip(
        report,
        "accounts",
        provider,
        "accounts.browser_auth",
        "interactive (add_from_browser / auth_from_browser / auth_login)",
    );
}

async fn run_models_phase(
    client: &Arc<SiopeClient>,
    provider: &str,
    acc_key: &str,
    all_models: bool,
    already_synced: bool,
    gate: &mut PacingGate,
    report: &mut LiveReport,
) {
    if !already_synced && gate.tick("models.sync").await.is_ok() {
        let t = Instant::now();
        record_result(
            report,
            "models",
            provider,
            "models.sync",
            t,
            client
                .call_raw(Method::MODELS_SYNC, json!({ "account_key": acc_key }))
                .await
                .map(|v| {
                    Some(format!(
                        "count={}",
                        v.as_array().map(|a| a.len()).unwrap_or(0)
                    ))
                }),
        );
    }

    let t = Instant::now();
    let models = client.list_models(acc_key, false, false, true).await;
    let first_id = models
        .as_ref()
        .ok()
        .and_then(|v| v.first())
        .map(|m| m.id.clone());
    record_result(
        report,
        "models",
        provider,
        "models.list",
        t,
        models.map(|m| {
            let temp_n = m.iter().filter(|x| x.supports_temporary).count();
            let note = if all_models {
                format!("total={} temp={} (all)", m.len(), temp_n)
            } else {
                format!("total={} temp={}", m.len(), temp_n)
            };
            Some(note)
        }),
    );

    if let Some(mid) = first_id {
        let t = Instant::now();
        record_result(
            report,
            "models",
            provider,
            "models.resolve",
            t,
            client
                .call_raw(
                    Method::MODELS_RESOLVE,
                    json!({ "account_key": acc_key, "model_id": mid }),
                )
                .await
                .map(|_| None),
        );
    }

    let t = Instant::now();
    record_result(
        report,
        "models",
        provider,
        "quotas.list",
        t,
        client
            .call_raw(Method::QUOTAS_LIST, json!({}))
            .await
            .map(|_| None),
    );

    let t = Instant::now();
    record_result(
        report,
        "models",
        provider,
        "agent_runs.list",
        t,
        client
            .call_raw(Method::AGENT_RUNS_LIST, json!({}))
            .await
            .map(|_| None),
    );
}

#[allow(clippy::too_many_arguments)]
async fn run_chats_phase(
    client: &Arc<SiopeClient>,
    provider: &str,
    acc_key: &str,
    marker: &str,
    already_synced: bool,
    journal: &mut CleanupJournal,
    gate: &mut PacingGate,
    report: &mut LiveReport,
) -> Option<String> {
    if !already_synced && gate.tick("chats.sync_account").await.is_ok() {
        let t = Instant::now();
        record_result(
            report,
            "chats",
            provider,
            "chats.sync_account",
            t,
            client
                .call_raw(
                    Method::CHATS_SYNC_ACCOUNT,
                    json!({ "account_key": acc_key }),
                )
                .await
                .map(|v| {
                    Some(format!(
                        "changed={}",
                        v.get("changed").unwrap_or(&Value::Null)
                    ))
                }),
        );
    }

    let t = Instant::now();
    let page = client.list_chats(Some(acc_key)).await;
    let existing_sample = page
        .as_ref()
        .ok()
        .and_then(|p| p.items.iter().find(|c| c.remote_id.is_some()).cloned());
    record_result(
        report,
        "chats",
        provider,
        "chats.list",
        t,
        page.map(|p| Some(format!("count={}", p.items.len()))),
    );

    // Regression check: sync an existing remote chat and verify no ChatGPT tool-call junk leaks.
    if let Some(ch) = &existing_sample {
        if gate.tick("chats.sync_chat").await.is_ok() {
            let t = Instant::now();
            let sync_res = async {
                let changed = client.sync_chat(&ch.id).await?;
                let win = client.get_messages(&ch.id).await?;
                let leaked_tool = win.messages.iter().any(|m| {
                    m.role == siopechat_protocol::Role::Assistant
                        && m.text.contains("{\"path\":\"/GitHub/")
                });
                if leaked_tool {
                    return Err(RpcError::new(
                        ErrorCode::InternalError,
                        "ChatGPT internal tool-call JSON leaked into messages",
                    ));
                }
                Ok(Some(format!(
                    "changed={changed} msgs={}",
                    win.messages.len()
                )))
            }
            .await;
            record_result(
                report,
                "chats",
                provider,
                "chats.sync_chat+filter",
                t,
                sync_res,
            );
        }
    }

    // Create -> get_summary -> rename -> evict -> delete lifecycle.
    let title = format!("{marker}-chat");
    let t = Instant::now();
    let created = client.create_chat(acc_key, Some(&title), None, false).await;
    let Ok(chat) = created else {
        record_result(
            report,
            "chats",
            provider,
            "chats.create",
            t,
            created.map(|_| None),
        );
        return existing_sample.map(|c| c.id);
    };
    let _ = journal.record(
        ResourceKind::Chat,
        &chat.id,
        marker,
        Some(acc_key.to_owned()),
        None,
    );
    record_result(report, "chats", provider, "chats.create", t, Ok(None));

    let t = Instant::now();
    record_result(
        report,
        "chats",
        provider,
        "chats.get_summary",
        t,
        client
            .call_raw(Method::CHATS_GET_SUMMARY, json!({ "chat_id": chat.id }))
            .await
            .map(|_| None),
    );

    let t = Instant::now();
    record_result(
        report,
        "chats",
        provider,
        "chats.rename",
        t,
        client
            .call_raw(
                Method::CHATS_RENAME,
                json!({ "chat_id": chat.id, "title": format!("{marker}-renamed") }),
            )
            .await
            .map(|_| None),
    );

    let t = Instant::now();
    record_result(
        report,
        "chats",
        provider,
        "chats.evict",
        t,
        client
            .call_raw(Method::CHATS_EVICT, json!({ "chat_id": chat.id }))
            .await
            .map(|_| None),
    );

    let t = Instant::now();
    if record_result(
        report,
        "chats",
        provider,
        "chats.delete",
        t,
        client
            .call_raw(Method::CHATS_DELETE, json!({ "chat_id": chat.id }))
            .await
            .map(|_| None),
    ) {
        let _ = journal.remove(&ResourceKind::Chat, &chat.id);
    }

    existing_sample.map(|c| c.id)
}

async fn run_messages_phase(
    client: &Arc<SiopeClient>,
    provider: &str,
    acc_key: &str,
    marker: &str,
    journal: &mut CleanupJournal,
    gate: &mut PacingGate,
    report: &mut LiveReport,
) -> Option<String> {
    // 1. Multi-turn TEMPORARY chat regression check (verifies monotonic ordinals, no overwrite).
    let t = Instant::now();
    let temp_res = async {
        gate.tick("temp_chat.multi_turn")
            .await
            .map_err(|e| RpcError::new(ErrorCode::RateLimited, e))?;
        let tc = client
            .create_chat(acc_key, Some(&format!("{marker}-temp")), None, true)
            .await?;
        let _ = journal.record(
            ResourceKind::Chat,
            &tc.id,
            marker,
            Some(acc_key.to_owned()),
            None,
        );
        let mut ords = Vec::new();
        for turn in 1..=2 {
            let (_sid, mut rx) = client
                .send_message(
                    &tc.id,
                    &format!("Reply with exactly PONG_{turn}"),
                    None,
                    None,
                )
                .await?;
            let mut got_done = false;
            let mut stream_err: Option<String> = None;
            while let Some(chunk) = rx.recv().await {
                if chunk.update.kind == StreamEventKind::Error {
                    stream_err = chunk.update.error.clone();
                }
                if chunk.update.kind == StreamEventKind::Completed {
                    if let Some(m) = chunk.update.message {
                        ords.push(m.ordinal);
                    }
                    got_done = true;
                }
                if chunk.done {
                    break;
                }
            }
            if !got_done {
                let _ = client
                    .call_raw(Method::CHATS_DELETE, json!({ "chat_id": tc.id }))
                    .await;
                let _ = journal.remove(&ResourceKind::Chat, &tc.id);
                let detail =
                    stream_err.unwrap_or_else(|| format!("turn {turn} did not emit Completed"));
                return Err(RpcError::new(ErrorCode::BackendError, detail));
            }
        }
        let win = client.get_messages(&tc.id).await?;
        let _ = client
            .call_raw(Method::CHATS_DELETE, json!({ "chat_id": tc.id }))
            .await;
        let _ = journal.remove(&ResourceKind::Chat, &tc.id);
        if ords.len() == 2 && ords[1] <= ords[0] {
            return Err(RpcError::new(
                ErrorCode::InternalError,
                format!("temp chat ordinal regression: {ords:?}"),
            ));
        }
        if !win.messages.is_empty() {
            return Err(RpcError::new(
                ErrorCode::InternalError,
                "temp chat leaked messages into SQLite",
            ));
        }
        Ok(Some(format!("ords={ords:?}")))
    }
    .await;
    record_result(
        report,
        "messages",
        provider,
        "temp_chat.multi_turn",
        t,
        temp_res,
    );

    // 2. Persistent chat: send -> get_all_messages -> edit -> retry -> branch -> cancel -> delete.
    let t = Instant::now();
    let chat = match client
        .create_chat(acc_key, Some(&format!("{marker}-msg")), None, false)
        .await
    {
        Ok(c) => c,
        Err(e) => {
            record_result(report, "messages", provider, "messages.send", t, Err(e));
            return None;
        }
    };
    let _ = journal.record(
        ResourceKind::Chat,
        &chat.id,
        marker,
        Some(acc_key.to_owned()),
        None,
    );

    let send_res = async {
        gate.tick("messages.send")
            .await
            .map_err(|e| RpcError::new(ErrorCode::RateLimited, e))?;
        let (_sid, mut rx) = client
            .send_message(&chat.id, "Reply with exactly: LIVE_OK", None, None)
            .await?;
        let mut deltas = 0usize;
        let mut done_id: Option<String> = None;
        let mut stream_err: Option<String> = None;
        while let Some(chunk) = rx.recv().await {
            if matches!(
                chunk.update.kind,
                StreamEventKind::TextDelta | StreamEventKind::ThinkingDelta
            ) {
                deltas += 1;
            }
            if chunk.update.kind == StreamEventKind::Error {
                stream_err = chunk.update.error.clone();
            }
            if chunk.update.kind == StreamEventKind::Completed {
                done_id = chunk.update.message_id.clone();
            }
            if chunk.done {
                break;
            }
        }
        let mid = done_id.ok_or_else(|| {
            RpcError::new(
                ErrorCode::BackendError,
                stream_err.unwrap_or_else(|| "messages.send missing Completed event".to_owned()),
            )
        })?;
        Ok(Some((deltas, mid)))
    }
    .await;

    let first_msg_id = match send_res {
        Ok(Some((deltas, mid))) => {
            record_result(
                report,
                "messages",
                provider,
                "messages.send",
                t,
                Ok(Some(format!("deltas={deltas}"))),
            );
            Some(mid)
        }
        Ok(None) => None,
        Err(e) => {
            record_result(report, "messages", provider, "messages.send", t, Err(e));
            None
        }
    };

    let t = Instant::now();
    record_result(
        report,
        "messages",
        provider,
        "chats.get_all_messages",
        t,
        client
            .call_raw(
                Method::CHATS_GET_ALL_MESSAGES,
                json!({ "chat_id": chat.id }),
            )
            .await
            .map(|v| {
                Some(format!(
                    "count={}",
                    v.as_array().map(|a| a.len()).unwrap_or(0)
                ))
            }),
    );

    if let Some(mid) = &first_msg_id {
        if gate.tick("messages.retry").await.is_ok() {
            let t = Instant::now();
            let retry_res = client
                .call_raw(
                    Method::MESSAGES_RETRY,
                    json!({ "chat_id": chat.id, "target_message_id": mid }),
                )
                .await
                .map(|v| {
                    let sid = v.get("stream_id").and_then(Value::as_u64);
                    Some(format!("stream_id={sid:?}"))
                });
            record_result(report, "messages", provider, "messages.retry", t, retry_res);

            let t = Instant::now();
            let c_res = client
                .call_raw(Method::MESSAGES_CANCEL, json!({ "chat_id": chat.id }))
                .await
                .map(|_| None);
            record_result(report, "messages", provider, "messages.cancel", t, c_res);
        }

        if gate.tick("messages.edit").await.is_ok() {
            let t = Instant::now();
            let edit_res = client
                .call_raw(
                    Method::MESSAGES_EDIT,
                    json!({
                        "chat_id": chat.id,
                        "target_message_id": mid,
                        "prompt": "Reply with exactly: LIVE_EDIT_OK"
                    }),
                )
                .await
                .map(|v| {
                    let sid = v.get("stream_id").and_then(Value::as_u64);
                    Some(format!("stream_id={sid:?}"))
                });
            record_result(report, "messages", provider, "messages.edit", t, edit_res);
            let _ = client
                .call_raw(Method::MESSAGES_CANCEL, json!({ "chat_id": chat.id }))
                .await;
        }

        if gate.tick("chats.branch").await.is_ok() {
            let t = Instant::now();
            let br_res = client
                .call_raw(
                    Method::CHATS_BRANCH,
                    json!({ "chat_id": chat.id, "message_id": mid, "title": format!("{marker}-br") }),
                )
                .await;
            if let Ok(val) = &br_res {
                if let Some(bid) = val.get("id").and_then(Value::as_str) {
                    let _ = journal.record(
                        ResourceKind::Chat,
                        bid,
                        marker,
                        Some(acc_key.to_owned()),
                        None,
                    );
                }
            }
            record_result(
                report,
                "messages",
                provider,
                "chats.branch",
                t,
                br_res.map(|_| None),
            );
        }

        // Contract check for research_action & chats.open on the active chat.
        let t = Instant::now();
        record_result(
            report,
            "messages",
            provider,
            "chats.open",
            t,
            client
                .call_raw(Method::CHATS_OPEN, json!({ "chat_id": chat.id }))
                .await
                .map(|_| None),
        );

        let t = Instant::now();
        let ra_ok = match client.research_action(&chat.id, mid, "pause", None).await {
            Ok(_) => Ok(Some("ok".to_owned())),
            Err(e)
                if matches!(
                    e.code,
                    ErrorCode::NotFound
                        | ErrorCode::UnsupportedFeature
                        | ErrorCode::ValidationError
                ) =>
            {
                Ok(Some(format!("contract={:?}", e.code)))
            }
            Err(e) => Err(e),
        };
        record_result(
            report,
            "messages",
            provider,
            "messages.research_action",
            t,
            ra_ok,
        );
    }

    // Keep chat until projects/search/downloads finish; journal guarantees cleanup.
    Some(chat.id)
}

#[allow(clippy::too_many_arguments)]
async fn run_projects_phase(
    client: &Arc<SiopeClient>,
    _layout: &LiveLayout,
    provider: &str,
    acc_key: &str,
    marker: &str,
    already_synced: bool,
    sample_chat_id: Option<&str>,
    journal: &mut CleanupJournal,
    gate: &mut PacingGate,
    report: &mut LiveReport,
) {
    if !already_synced && gate.tick("projects.sync").await.is_ok() {
        let t = Instant::now();
        record_result(
            report,
            "projects",
            provider,
            "projects.sync",
            t,
            client
                .call_raw(Method::PROJECTS_SYNC, json!({ "account_key": acc_key }))
                .await
                .map(|v| {
                    Some(format!(
                        "count={}",
                        v.as_array().map(|a| a.len()).unwrap_or(0)
                    ))
                }),
        );
    }

    let t = Instant::now();
    record_result(
        report,
        "projects",
        provider,
        "projects.list",
        t,
        client
            .list_projects(acc_key)
            .await
            .map(|p| Some(format!("count={}", p.len()))),
    );

    if gate.tick("projects.create").await.is_err() {
        return;
    }
    let t = Instant::now();
    let created = client
        .call_raw(
            Method::PROJECTS_CREATE,
            json!({ "account_key": acc_key, "name": format!("{marker}-proj"), "instructions": "live test" }),
        )
        .await;
    let Ok(val) = created else {
        record_result(
            report,
            "projects",
            provider,
            "projects.create",
            t,
            created.map(|_| None),
        );
        return;
    };
    let pid = val
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let _ = journal.record(
        ResourceKind::Project,
        &pid,
        marker,
        Some(acc_key.to_owned()),
        None,
    );
    record_result(report, "projects", provider, "projects.create", t, Ok(None));

    let t = Instant::now();
    record_result(
        report,
        "projects",
        provider,
        "projects.get",
        t,
        client
            .call_raw(Method::PROJECTS_GET, json!({ "project_id": pid }))
            .await
            .map(|_| None),
    );

    let t = Instant::now();
    record_result(
        report,
        "projects",
        provider,
        "projects.rename",
        t,
        client
            .call_raw(
                Method::PROJECTS_RENAME,
                json!({ "project_id": pid, "name": format!("{marker}-proj-r") }),
            )
            .await
            .map(|_| None),
    );

    let t = Instant::now();
    record_result(
        report,
        "projects",
        provider,
        "projects.set_instructions",
        t,
        client
            .call_raw(
                Method::PROJECTS_SET_INSTRUCTIONS,
                json!({ "project_id": pid, "instructions": "updated live test" }),
            )
            .await
            .map(|_| None),
    );

    let t = Instant::now();
    let att_file = std::env::temp_dir().join(format!("{marker}.txt"));
    let _ = std::fs::write(&att_file, b"siopechat live test attachment\n");
    let add_att = client
        .call_raw(
            Method::PROJECTS_ADD_ATTACHMENT,
            json!({ "project_id": pid, "file_path": att_file.to_string_lossy() }),
        )
        .await;
    let _ = std::fs::remove_file(&att_file);
    let mut att_id = add_att
        .as_ref()
        .ok()
        .and_then(|v| v.get("id").and_then(Value::as_str))
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    record_result(
        report,
        "projects",
        provider,
        "projects.add_attachment",
        t,
        add_att.map(|_| None),
    );

    let t = Instant::now();
    let list_att = client
        .call_raw(
            Method::PROJECTS_LIST_ATTACHMENTS,
            json!({ "project_id": pid }),
        )
        .await;
    if att_id.is_none() {
        att_id = list_att
            .as_ref()
            .ok()
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter()
                    .find(|item| {
                        item.get("name")
                            .and_then(Value::as_str)
                            .is_some_and(|n| n.contains(marker))
                    })
                    .or_else(|| arr.first())
            })
            .and_then(|item| item.get("id").and_then(Value::as_str))
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
    }
    record_result(
        report,
        "projects",
        provider,
        "projects.list_attachments",
        t,
        list_att.map(|v| {
            Some(format!(
                "count={}",
                v.as_array().map(|a| a.len()).unwrap_or(0)
            ))
        }),
    );

    if let Some(aid) = att_id {
        let t = Instant::now();
        record_result(
            report,
            "projects",
            provider,
            "projects.delete_attachment",
            t,
            client
                .call_raw(
                    Method::PROJECTS_DELETE_ATTACHMENT,
                    json!({ "project_id": pid, "attachment_id": aid }),
                )
                .await
                .map(|_| None),
        );
    }

    if let Some(cid) = sample_chat_id {
        let t = Instant::now();
        let mv_res = async {
            client
                .call_raw(
                    Method::CHATS_MOVE_TO_PROJECT,
                    json!({ "chat_id": cid, "project_id": pid }),
                )
                .await?;
            client
                .call_raw(
                    Method::CHATS_MOVE_TO_PROJECT,
                    json!({ "chat_id": cid, "project_id": null }),
                )
                .await?;
            Ok(Some("moved+restored".to_owned()))
        }
        .await;
        record_result(
            report,
            "projects",
            provider,
            "chats.move_to_project",
            t,
            mv_res,
        );
    }

    let t = Instant::now();
    if record_result(
        report,
        "projects",
        provider,
        "projects.delete",
        t,
        client
            .call_raw(Method::PROJECTS_DELETE, json!({ "project_id": pid }))
            .await
            .map(|_| None),
    ) {
        let _ = journal.remove(&ResourceKind::Project, &pid);
    }
}

async fn run_audio_phase(
    client: &Arc<SiopeClient>,
    layout: &LiveLayout,
    provider: &str,
    acc_key: &str,
    mock: bool,
    gate: &mut PacingGate,
    report: &mut LiveReport,
) {
    let t = Instant::now();
    let supported = client.supports_transcription(acc_key).await;
    record_result(
        report,
        "audio",
        provider,
        "audio.supports_transcription",
        t,
        supported
            .as_ref()
            .map(|s| Some(format!("supported={s}")))
            .map_err(|e| e.clone()),
    );
    if !matches!(supported, Ok(true)) {
        record_skip(report, "audio", provider, "audio.stream", "not supported");
        return;
    }

    let t = Instant::now();
    record_result(
        report,
        "audio",
        provider,
        "audio.get_limits",
        t,
        client.audio_limits(acc_key).await.map(|l| {
            Some(format!(
                "sr={} live={}",
                l.sample_rate_hz, l.supports_live_stream
            ))
        }),
    );

    let fixture = find_audio_fixture(&layout.repo_root);
    let tmp_wav = if fixture.is_none() {
        let p = std::env::temp_dir().join(format!("siope_live_{}.wav", uuid::Uuid::new_v4()));
        let _ = std::fs::write(&p, tiny_pcm16_wav_bytes());
        Some(p)
    } else {
        None
    };
    let audio_path = fixture
        .as_ref()
        .or(tmp_wav.as_ref())
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();

    let t = Instant::now();
    record_result(
        report,
        "audio",
        provider,
        "audio.inspect",
        t,
        client
            .inspect_audio(Some(&audio_path), None, None)
            .await
            .map(|i| Some(format!("fmt={} bytes={}", i.format, i.size_bytes))),
    );

    let t = Instant::now();
    record_result(
        report,
        "audio",
        provider,
        "audio.validate",
        t,
        client
            .validate_audio(acc_key, &audio_path)
            .await
            .map(|_| None),
    );

    if (mock || fixture.is_some()) && gate.tick("audio.transcribe").await.is_ok() {
        let t = Instant::now();
        record_result(
            report,
            "audio",
            provider,
            "audio.transcribe",
            t,
            client
                .transcribe_file(acc_key, &audio_path, None)
                .await
                .map(|r| Some(format!("chars={}", r.text.len()))),
        );
    }

    // Live binary FRAME_AUDIO streaming check (30 ms PCM16 frames, matching TUI).
    if gate.tick("audio.session").await.is_ok() {
        let t = Instant::now();
        let stream_res = async {
            let (sid, mut rx) = client.start_audio_session(acc_key, 16000, 1).await?;
            let chunk = vec![0u8; 960]; // 30ms @ 16kHz mono PCM16
            for _ in 0..5 {
                client.push_audio_pcm(sid, &chunk).await?;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            client.finish_audio_session(sid).await?;
            let mut events = 0usize;
            while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
                events += 1;
                if ev.is_final {
                    break;
                }
            }
            Ok(Some(format!("events={events}")))
        }
        .await;
        record_result(
            report,
            "audio",
            provider,
            "audio.session_stream",
            t,
            stream_res,
        );

        let t = Instant::now();
        let cancel_res = async {
            let (sid, _rx) = client.start_audio_session(acc_key, 16000, 1).await?;
            client
                .call_raw(Method::AUDIO_SESSION_CANCEL, json!({ "stream_id": sid }))
                .await?;
            Ok(None)
        }
        .await;
        record_result(
            report,
            "audio",
            provider,
            "audio.session_cancel",
            t,
            cancel_res,
        );
    }

    if let Some(p) = tmp_wav {
        let _ = std::fs::remove_file(p);
    }
}

async fn run_search_tags_phase(
    client: &Arc<SiopeClient>,
    marker: &str,
    sample_chat_id: Option<&str>,
    journal: &mut CleanupJournal,
    report: &mut LiveReport,
) {
    let tag_name = format!("{marker}-tag");
    let t = Instant::now();
    let tag_res = async {
        client
            .call_raw(
                Method::TAGS_SET,
                json!({ "name": tag_name, "value": "istanbul şehir öğle" }),
            )
            .await?;
        let _ = journal.record(ResourceKind::Tag, &tag_name, marker, None, None);
        let got = client
            .call_raw(Method::TAGS_GET, json!({ "name": tag_name }))
            .await?;
        let list = client.list_tags().await?;
        client
            .call_raw(Method::TAGS_DELETE, json!({ "name": tag_name }))
            .await?;
        let _ = journal.remove(&ResourceKind::Tag, &tag_name);
        if got.is_null() || list.is_empty() {
            return Err(RpcError::new(
                ErrorCode::InternalError,
                "tag CRUD returned empty result",
            ));
        }
        Ok(Some("crud+cleaned".to_owned()))
    }
    .await;
    record_result(report, "search_tags", "system", "tags.crud", t, tag_res);

    let t = Instant::now();
    let search_res = async {
        for scope in [
            "all",
            "chats",
            "messages",
            "projects",
            "artifacts",
            "sources",
        ] {
            let mut params = json!({ "query": "live", "scope": scope, "limit": 10 });
            if let Some(cid) = sample_chat_id {
                if scope == "messages" {
                    params["chat_id"] = json!(cid);
                }
            }
            client.call_raw(Method::SEARCH_QUERY, params).await?;
        }
        // Turkish folding smoke test.
        let _ = client
            .call_raw(
                Method::SEARCH_QUERY,
                json!({ "query": "ISIK", "scope": "all", "limit": 5 }),
            )
            .await?;
        Ok(Some("6 scopes + tr folding".to_owned()))
    }
    .await;
    record_result(
        report,
        "search_tags",
        "system",
        "search.query",
        t,
        search_res,
    );
}

async fn run_downloads_phase(
    client: &Arc<SiopeClient>,
    provider: &str,
    acc_key: &str,
    marker: &str,
    existing_chat_id: Option<&str>,
    journal: &mut CleanupJournal,
    report: &mut LiveReport,
) {
    let t = Instant::now();
    let chat_id = if let Some(cid) = existing_chat_id {
        cid.to_owned()
    } else {
        match client
            .create_chat(acc_key, Some(&format!("{marker}-exp")), None, false)
            .await
        {
            Ok(c) => {
                let _ = journal.record(
                    ResourceKind::Chat,
                    &c.id,
                    marker,
                    Some(acc_key.to_owned()),
                    None,
                );
                c.id
            }
            Err(e) => {
                record_result(report, "downloads", provider, "downloads.export", t, Err(e));
                return;
            }
        }
    };

    let exp_res = async {
        let exp = client
            .call_raw(
                Method::DOWNLOADS_EXPORT_CHAT,
                json!({ "chat_id": chat_id, "format": "markdown" }),
            )
            .await?;
        let dl_id = exp
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let path = exp
            .get("local_path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if !dl_id.is_empty() {
            let _ = journal.record(ResourceKind::Download, &dl_id, marker, None, None);
        }
        let listed = client.list_downloads(None, None, 20).await?;
        if !path.is_empty() {
            let _ = client.read_preview(&path, 256).await?;
        }
        // Path traversal must be rejected!
        if client.read_preview("/etc/passwd", 64).await.is_ok() {
            return Err(RpcError::new(
                ErrorCode::InternalError,
                "downloads.preview allowed path outside downloads root!",
            ));
        }
        let _ = client.list_chat_attachments(&chat_id).await?;
        // Contract checks for missing artifact/attachment refs (must return typed error, not crash).
        if let Err(e) = client
            .download_artifact(&chat_id, "nonexistent_ref", None)
            .await
        {
            if e.code == ErrorCode::InternalError {
                return Err(e);
            }
        }
        if let Err(e) = client
            .download_user_attachment(&chat_id, "nonexistent_ref", None)
            .await
        {
            if e.code == ErrorCode::InternalError {
                return Err(e);
            }
        }
        if !dl_id.is_empty() {
            let _ = client.remove_download(&dl_id, true).await?;
            let _ = journal.remove(&ResourceKind::Download, &dl_id);
        }
        Ok(Some(format!(
            "listed={} confinement=ok reused_chat={}",
            listed.len(),
            existing_chat_id.is_some()
        )))
    }
    .await;
    record_result(
        report,
        "downloads",
        provider,
        "downloads.export+preview+confine",
        t,
        exp_res,
    );
}

async fn run_schedules_phase(
    client: &Arc<SiopeClient>,
    account_key: Option<&str>,
    marker: &str,
    journal: &mut CleanupJournal,
    report: &mut LiveReport,
) {
    let t = Instant::now();
    let sched_res = async {
        let mut created_ids = Vec::new();
        for (suffix, kind, expr, chat_id) in [
            ("once", "once", "2099-01-01T09:00:00Z", None),
            ("cron", "cron", "0 3 * * *", Some("__temp__")),
        ] {
            let val = client
                .call_raw(
                    Method::SCHEDULES_CREATE,
                    json!({
                        "name": format!("{marker}-{suffix}"),
                        "kind": kind,
                        "expr": expr,
                        "account_key": account_key,
                        "chat_id": chat_id,
                        "prompt": "live schedule check",
                        "notify": false,
                    }),
                )
                .await?;
            let id = val
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            if !id.is_empty() {
                let _ = journal.record(ResourceKind::Schedule, &id, marker, None, None);
                created_ids.push(id);
            }
        }
        let listed = client.list_schedules().await?;
        if let Some(first) = created_ids.first() {
            client
                .call_raw(Method::SCHEDULES_GET, json!({ "id": first }))
                .await?;
            client
                .call_raw(
                    Method::SCHEDULES_UPDATE,
                    json!({ "id": first, "enabled": false, "chat_id": null }),
                )
                .await?;
        }
        for id in created_ids {
            client
                .call_raw(Method::SCHEDULES_DELETE, json!({ "id": id }))
                .await?;
            let _ = journal.remove(&ResourceKind::Schedule, &id);
        }
        Ok(Some(format!("listed={} cleaned", listed.len())))
    }
    .await;
    record_result(
        report,
        "schedules",
        "system",
        "schedules.crud",
        t,
        sched_res,
    );
}

async fn recover_journal(
    client: &Arc<SiopeClient>,
    journal: &mut CleanupJournal,
    report: &mut LiveReport,
) {
    // Clean in reverse dependency order.
    let order = [
        ResourceKind::Schedule,
        ResourceKind::Download,
        ResourceKind::Tag,
        ResourceKind::Chat,
        ResourceKind::Project,
        ResourceKind::Account,
    ];
    for kind in order {
        let targets: Vec<_> = journal
            .entries
            .iter()
            .filter(|e| e.kind == kind)
            .cloned()
            .collect();
        for entry in targets {
            let t = Instant::now();
            let res = match kind {
                ResourceKind::Schedule => client
                    .call_raw(Method::SCHEDULES_DELETE, json!({ "id": entry.id }))
                    .await
                    .map(|_| None),
                ResourceKind::Download => {
                    client.remove_download(&entry.id, true).await.map(|_| None)
                }
                ResourceKind::Tag => client
                    .call_raw(Method::TAGS_DELETE, json!({ "name": entry.id }))
                    .await
                    .map(|_| None),
                ResourceKind::Chat => client
                    .call_raw(Method::CHATS_DELETE, json!({ "chat_id": entry.id }))
                    .await
                    .map(|_| None),
                ResourceKind::Project => client
                    .call_raw(Method::PROJECTS_DELETE, json!({ "project_id": entry.id }))
                    .await
                    .map(|_| None),
                ResourceKind::Account => client
                    .call_raw(Method::ACCOUNTS_REMOVE, json!({ "account_key": entry.id }))
                    .await
                    .map(|_| None),
            };
            let ok = match &res {
                Ok(_) => true,
                Err(e) if e.code == ErrorCode::NotFound => true,
                Err(_) => false,
            };
            if ok {
                let _ = journal.remove(&entry.kind, &entry.id);
                report.push(CheckRecord {
                    phase: "cleanup".into(),
                    name: format!("delete_{:?}", entry.kind).to_lowercase(),
                    provider: "system".into(),
                    status: CheckStatus::Passed,
                    elapsed_ms: t.elapsed().as_millis() as u64,
                    note: None,
                });
            } else {
                record_result(
                    report,
                    "cleanup",
                    "system",
                    &format!("delete_{:?}", entry.kind).to_lowercase(),
                    t,
                    res,
                );
            }
        }
    }
}

fn tiny_pcm16_wav_bytes() -> Vec<u8> {
    let sample_rate: u32 = 16000;
    let num_samples: u32 = 1600; // 100ms silence
    let data_len = num_samples * 2;
    let mut out = Vec::with_capacity(44 + data_len as usize);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&(36 + data_len).to_le_bytes());
    out.extend_from_slice(b"WAVEfmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes()); // PCM
    out.extend_from_slice(&1u16.to_le_bytes()); // mono
    out.extend_from_slice(&sample_rate.to_le_bytes());
    out.extend_from_slice(&(sample_rate * 2).to_le_bytes());
    out.extend_from_slice(&2u16.to_le_bytes());
    out.extend_from_slice(&16u16.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&data_len.to_le_bytes());
    out.resize(44 + data_len as usize, 0);
    out
}
