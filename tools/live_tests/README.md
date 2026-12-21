# SiopeChat Backend Rust Live Tests (`tools/live_tests`)

Full-stack end-to-end Rust runner exercising the real runtime pipeline:

```text
siopechat-live-tests -> SiopeClient (src/client) -> siopechat-daemon (src/daemon)
                     -> siopechat-backend (src/backend) -> webai-provider
```

Matches the safety model of `webai-provider/tools/live_tests`:

- **Private credentials:** `./.config/credentials.json` (directory mode `0700`, file mode `0600`, no symlinks, must be Git-ignored; secrets are never printed).
- **Isolated runtime data:** `./data/daemon/` holds the SQLite DB, encrypted secrets, lock file, socket, and exports so `~/.siopechat/` is never touched.
- **Crash-safe cleanup journal:** `./data/cleanup_journal.json` tracks every created chat, project, schedule, tag, download, and imported account. Run `--recover` if a previous run was interrupted.
- **Sanitized report:** `./data/live_report.json` records statuses and timings without cookies, tokens, prompts, responses, or raw remote IDs.

## Credentials setup

Uses the exact same v1 JSON format as `webai-provider/tools/live_tests`:

```sh
cargo run -p siopechat-live-tests -- --init-config
```

Edit `./.config/credentials.json` locally and keep permissions at `0700` / `0600`.

## Usage

```sh
# 1. Build daemon binary
cargo build -p siopechat-daemon

# 2. Full offline pipeline verification (no provider network calls)
cargo run -p siopechat-live-tests -- --mock

# 3. Full live run across all configured accounts in ./.config/credentials.json
cargo run -p siopechat-live-tests

# 4. Single provider or specific phase
cargo run -p siopechat-live-tests -- --provider gemini
cargo run -p siopechat-live-tests -- --provider chatgpt --phase chats --phase messages

# 5. List available phases or recover interrupted cleanup
cargo run -p siopechat-live-tests -- --list-phases
cargo run -p siopechat-live-tests -- --recover
```

## Phases

`daemon`, `accounts`, `models`, `chats`, `messages`, `projects`, `search_tags`, `downloads`, `audio`, `schedules`.

Key regression checks built into the suite:
- Single daemon instance per `--root` (`single_daemon_lock`).
- Existing chat `sync_chat` parser + ChatGPT internal tool-call JSON filter (`chats.sync_chat+filter`).
- Multi-turn temporary chat monotonic ordinals with zero SQLite persistence (`temp_chat.multi_turn`).
- Live binary `FRAME_AUDIO` 30 ms PCM16 streaming + cancel leak check (`audio.session_stream`, `audio.session_cancel`).
- Export preview path-traversal confinement (`downloads.export+preview+confine`).
- Turkish search folding across all scopes (`search.query`).
