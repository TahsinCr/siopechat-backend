//! CLI entry point for `siopechat-live-tests`.
//!
//! Uses `./.config/credentials.json` (mode 0700/0600, git-ignored) and `./data/`
//! for isolated daemon state, cleanup journal, and sanitized report output.

mod config;
mod journal;
mod report;
mod runner;

use std::path::PathBuf;
use std::process::ExitCode;

use config::{find_repo_root, LiveLayout};
use runner::{run_suite, RunOptions, ALL_PHASES};

fn print_help() {
    println!(
        "siopechat-live-tests — Full-stack Rust live test runner for siopechat-backend\n\
         \n\
         USAGE:\n\
         \x20 cargo run -p siopechat-live-tests -- [OPTIONS]\n\
         \n\
         OPTIONS:\n\
         \x20 --init-config           Create template .config/credentials.json (0600) and exit\n\
         \x20 --mock                  Run full pipeline against daemon --mock mode (no network)\n\
         \x20 --provider <name>       Limit live run to one provider (chatgpt|claude|gemini|grok)\n\
         \x20 --account <alias>       Select one account alias from .config/credentials.json\n\
         \x20 --phase <name>          Run specific phase (repeatable; see --list-phases)\n\
         \x20 --all-models            Mark full model catalog sweep in report\n\
         \x20 --skip-audio            Skip audio transcription and streaming checks\n\
         \x20 --allow-autostart       Also exercise daemon.set_autostart\n\
         \x20 --keep-data             Keep created test data (clean later with --recover)\n\
         \x20 --recover               Clean pending entries from ./data/cleanup_journal.json\n\
         \x20 --daemon-bin <path>     Explicit path to siopechat-daemon binary\n\
         \x20 --list-phases           Print available test phases and exit\n\
         \x20 -h, --help              Show this help\n\
         \n\
         PATHS:\n\
         \x20 ./.config/credentials.json   Private credentials (0700 dir / 0600 file, git-ignored)\n\
         \x20 ./data/daemon/               Isolated daemon root (SQLite, lock, socket, exports)\n\
         \x20 ./data/cleanup_journal.json  Crash-safe recovery journal\n\
         \x20 ./data/live_report.json      Sanitized test report (zero secrets/IDs/prompts)"
    );
}

fn parse_args() -> Result<Option<(RunOptions, bool)>, String> {
    let mut opts = RunOptions {
        provider_filter: None,
        account_filter: None,
        phases: Vec::new(),
        mock: false,
        all_models: false,
        skip_audio: false,
        keep_data: false,
        recover_only: false,
        allow_autostart: false,
        daemon_bin: None,
    };
    let mut init_config = false;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                print_help();
                return Ok(None);
            }
            "--list-phases" => {
                for p in ALL_PHASES {
                    println!("{p}");
                }
                return Ok(None);
            }
            "--init-config" => init_config = true,
            "--mock" => opts.mock = true,
            "--all-models" => opts.all_models = true,
            "--skip-audio" => opts.skip_audio = true,
            "--keep-data" => opts.keep_data = true,
            "--recover" => opts.recover_only = true,
            "--allow-autostart" => opts.allow_autostart = true,
            "--provider" => {
                let val = args
                    .next()
                    .ok_or_else(|| "--provider requires a value".to_owned())?;
                opts.provider_filter = Some(val);
            }
            "--account" => {
                let val = args
                    .next()
                    .ok_or_else(|| "--account requires a value".to_owned())?;
                opts.account_filter = Some(val);
            }
            "--phase" => {
                let val = args
                    .next()
                    .ok_or_else(|| "--phase requires a value".to_owned())?;
                if !ALL_PHASES.contains(&val.as_str()) {
                    return Err(format!(
                        "Unknown phase '{val}'. Valid phases: {}",
                        ALL_PHASES.join(", ")
                    ));
                }
                opts.phases.push(val);
            }
            "--daemon-bin" => {
                let val = args
                    .next()
                    .ok_or_else(|| "--daemon-bin requires a path".to_owned())?;
                opts.daemon_bin = Some(PathBuf::from(val));
            }
            other => return Err(format!("Unknown argument: {other} (try --help)")),
        }
    }
    Ok(Some((opts, init_config)))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let parsed = match parse_args() {
        Ok(Some(v)) => v,
        Ok(None) => return ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let (opts, init_config) = parsed;

    let repo_root = match find_repo_root() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let layout = LiveLayout::from_repo_root(repo_root);

    if init_config {
        if let Err(e) = layout.ensure_sample_credentials_template() {
            eprintln!("error: {e}");
            return ExitCode::from(1);
        }
        println!(
            "Created private credentials template at {}",
            layout.credentials_file.display()
        );
        return ExitCode::SUCCESS;
    }

    match run_suite(&layout, &opts).await {
        Ok(report) => {
            if report.totals.failed > 0 {
                ExitCode::FAILURE
            } else if report.cleanup_remaining > 0 {
                ExitCode::from(2)
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::from(1)
        }
    }
}
