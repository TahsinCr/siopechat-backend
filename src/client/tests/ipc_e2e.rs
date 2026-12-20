//! End-to-end IPC integration tests against the real `siopechat-daemon --mock` binary.

use std::path::PathBuf;
use std::time::Duration;

use siopechat_client::{ConnectOptions, SiopeClient};
use siopechat_protocol::{RawCookie, StreamEventKind};

fn daemon_bin() -> PathBuf {
    let cur = std::env::current_exe().unwrap();
    for anc in cur.ancestors() {
        let cand = anc.join(if cfg!(windows) {
            "siopechat-daemon.exe"
        } else {
            "siopechat-daemon"
        });
        if cand.is_file() {
            return cand;
        }
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/debug")
        .join(if cfg!(windows) {
            "siopechat-daemon.exe"
        } else {
            "siopechat-daemon"
        })
}

#[tokio::test]
async fn end_to_end_single_daemon_stream_audio_and_filtering() {
    let dir = tempfile::tempdir().unwrap();
    let opts = ConnectOptions {
        root: Some(dir.path().to_path_buf()),
        client_name: "test-client-1".into(),
        client_version: "2.0.0".into(),
        daemon_bin: Some(daemon_bin()),
        candidate_daemon_version: None,
        auto_spawn: true,
        mock: true,
    };
    let mut opts2 = opts.clone();
    opts2.client_name = "test-client-2".into();

    // Connect two clients concurrently -> both must land on the exact same daemon PID.
    let (c1, c2) = tokio::join!(SiopeClient::connect(opts), SiopeClient::connect(opts2));
    let c1 = c1.expect("client 1 connect");
    let c2 = c2.expect("client 2 connect");
    assert_eq!(c1.server_hello().daemon_pid, c2.server_hello().daemon_pid);

    // Ping & events subscription.
    c2.enable_events().await.unwrap();
    let mut ev_rx = c2.subscribe_events();
    let pong = c1.ping().await.unwrap();
    assert_eq!(pong["pong"], true);

    // Atomic + idempotent cookie import.
    let cookies = vec![RawCookie {
        name: "__Secure-next-auth.session-token".into(),
        value: "tok-123".into(),
        domain: "chatgpt.com".into(),
        path: "/".into(),
        expires_unix: 0,
        secure: true,
    }];
    let acc1 = c1
        .import_cookies("chatgpt", Some("main"), &cookies, Some("req-1".into()))
        .await
        .unwrap();
    // Same idempotency key returns the exact same account (not DuplicateSession).
    let acc1_replay = c1
        .import_cookies("chatgpt", Some("main"), &cookies, Some("req-1".into()))
        .await
        .unwrap();
    assert_eq!(acc1.key, acc1_replay.key);

    // Second client receives sanitized broadcast event (no cookie secrets!).
    let ev = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev.event_type, "account.added");
    assert!(!ev.data.contains_key("cookie"));

    // Model context filtering: temporary=true excludes -wm models.
    let all_models = c1
        .list_models(&acc1.key, false, false, false)
        .await
        .unwrap();
    assert!(all_models.iter().any(|m| m.work_mode));
    let temp_models = c1.list_models(&acc1.key, false, true, false).await.unwrap();
    assert!(!temp_models.is_empty());
    assert!(temp_models
        .iter()
        .all(|m| !m.work_mode && m.supports_temporary));

    // Create chat and stream message (mock emits empty TextEnd; text must be preserved!).
    let chat = c1
        .create_chat(&acc1.key, Some("İstanbul Testi"), None, false)
        .await
        .unwrap();
    let (_sid, mut rx) = c1
        .send_message(&chat.id, "merhaba dunya", Some("gpt-6-2-instant"), None)
        .await
        .unwrap();
    let mut final_text = String::new();
    let mut saw_gen_end = false;
    while let Some(chunk) = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for stream chunk")
    {
        if chunk.update.kind == StreamEventKind::GenerationEnd {
            saw_gen_end = true;
            assert_eq!(
                chunk.update.message.as_ref().unwrap().text,
                "[chatgpt] Echo: merhaba dunya"
            );
        }
        if chunk.update.kind == StreamEventKind::Completed {
            final_text = chunk.update.message.unwrap().text;
        }
        if chunk.done {
            break;
        }
    }
    assert!(saw_gen_end);
    assert_eq!(final_text, "[chatgpt] Echo: merhaba dunya");

    // Zero-base64 binary 0x02 audio streaming roundtrip.
    let (aid, mut arx) = c1.start_audio_session(&acc1.key, 16000, 1).await.unwrap();
    c1.push_audio_pcm(aid, &[0u8; 320]).await.unwrap();
    c1.push_audio_pcm(aid, &[1u8; 320]).await.unwrap();
    c1.finish_audio_session(aid).await.unwrap();
    let mut final_audio = String::new();
    while let Some(aev) = tokio::time::timeout(Duration::from_secs(2), arx.recv())
        .await
        .expect("timed out waiting for audio event")
    {
        if aev.is_final {
            final_audio = aev.text;
            break;
        }
    }
    assert_eq!(final_audio, "mock-dictated:640");

    // Unicode/Turkish search across persisted chats.
    let hits = c2.search("istanbul").await.unwrap();
    assert!(hits.iter().any(|h| h.id == chat.id));
}
