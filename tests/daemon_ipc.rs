//! End-to-end IPC integration tests against the real `siopechat-daemon --mock` binary.

use std::time::Duration;

use siopechat_client::{ConnectOptions, SiopeClient};
use siopechat_protocol::{RawCookie, StreamEventKind};
use siopechat_tests_common::daemon_bin;

#[tokio::test]
async fn end_to_end_single_daemon_stream_audio_schedules_and_new_rpcs() {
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

    // Two concurrent clients must share the exact same daemon PID.
    let (c1, c2) = tokio::join!(SiopeClient::connect(opts), SiopeClient::connect(opts2));
    let c1 = c1.expect("client 1 connect");
    let c2 = c2.expect("client 2 connect");
    assert_eq!(c1.server_hello().daemon_pid, c2.server_hello().daemon_pid);

    c2.enable_events().await.unwrap();
    let mut ev_rx = c2.subscribe_events();
    assert_eq!(c1.ping().await.unwrap()["pong"], true);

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
    let acc1_replay = c1
        .import_cookies("chatgpt", Some("main"), &cookies, Some("req-1".into()))
        .await
        .unwrap();
    assert_eq!(acc1.key, acc1_replay.key);

    let ev = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev.event_type, "account.added");
    assert!(!ev.data.contains_key("cookie"));

    // Verify returns structured VerifyAccountResult.
    let ver = c1.verify_account(&acc1.key).await.unwrap();
    assert_eq!(ver.account.key, acc1.key);

    // Model context filtering.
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

    // Streaming message preserves accumulated text on empty TextEnd.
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

    // sync_chat, audio supports_transcription, and downloads list work over real IPC.
    assert!(!c1.sync_chat(&chat.id).await.unwrap());
    assert!(c1.supports_transcription(&acc1.key).await.unwrap());
    assert!(c1.list_downloads(None, None, 10).await.unwrap().is_empty());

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

#[tokio::test]
async fn temp_chat_multi_turn_monotonic_ordinals_and_zero_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let opts = ConnectOptions {
        root: Some(dir.path().to_path_buf()),
        client_name: "temp-ord-test".into(),
        client_version: "2.0.0".into(),
        daemon_bin: Some(daemon_bin()),
        candidate_daemon_version: None,
        auto_spawn: true,
        mock: true,
    };
    let c = SiopeClient::connect(opts).await.unwrap();
    let acc = c
        .import_cookies(
            "chatgpt",
            Some("temp_acc"),
            &[RawCookie {
                name: "__Secure-next-auth.session-token".into(),
                value: "tok-temp".into(),
                domain: "chatgpt.com".into(),
                path: "/".into(),
                expires_unix: 0,
                secure: true,
            }],
            None,
        )
        .await
        .unwrap();

    let tmp = c
        .create_chat(&acc.key, Some("Temp"), None, true)
        .await
        .unwrap();
    assert!(tmp.temporary);

    let mut assistant_ords = Vec::new();
    for prompt in ["turn one", "turn two"] {
        let (_sid, mut rx) = c
            .send_message(&tmp.id, prompt, Some("gpt-6-2-instant"), None)
            .await
            .unwrap();
        while let Some(chunk) = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("temp turn timed out")
        {
            if chunk.update.kind == StreamEventKind::Completed {
                assistant_ords.push(chunk.update.message.unwrap().ordinal);
            }
            if chunk.done {
                break;
            }
        }
    }
    assert_eq!(assistant_ords.len(), 2);
    assert!(
        assistant_ords[1] > assistant_ords[0],
        "expected monotonic temp ordinals, got {assistant_ords:?}"
    );
    assert!(c.list_chats(Some(&acc.key)).await.unwrap().items.is_empty());
}

#[tokio::test]
async fn daemon_scheduler_fires_persistent_reuse_and_temp_sentinel() {
    let dir = tempfile::tempdir().unwrap();
    let opts = ConnectOptions {
        root: Some(dir.path().to_path_buf()),
        client_name: "sched-test".into(),
        client_version: "2.0.0".into(),
        daemon_bin: Some(daemon_bin()),
        candidate_daemon_version: None,
        auto_spawn: true,
        mock: true,
    };
    let c = SiopeClient::connect(opts).await.unwrap();
    let acc = c
        .import_cookies(
            "chatgpt",
            Some("sched_acc"),
            &[RawCookie {
                name: "__Secure-next-auth.session-token".into(),
                value: "tok-sched".into(),
                domain: "chatgpt.com".into(),
                path: "/".into(),
                expires_unix: 0,
                secure: true,
            }],
            None,
        )
        .await
        .unwrap();

    let due_at = (chrono::Utc::now() + chrono::Duration::seconds(1)).to_rfc3339();
    let s_persist = c
        .call_raw(
            siopechat_protocol::Method::SCHEDULES_CREATE,
            serde_json::json!({
                "name": "persist-once",
                "kind": "once",
                "expr": due_at,
                "account_key": acc.key,
                "prompt": "ping persistent",
                "misfire_policy": "run_once"
            }),
        )
        .await
        .unwrap();
    let s_temp = c
        .call_raw(
            siopechat_protocol::Method::SCHEDULES_CREATE,
            serde_json::json!({
                "name": "temp-once",
                "kind": "once",
                "expr": due_at,
                "account_key": acc.key,
                "chat_id": "__temp__",
                "prompt": "ping temp",
                "misfire_policy": "run_once"
            }),
        )
        .await
        .unwrap();
    let pid = s_persist["id"].as_str().unwrap().to_owned();
    let tid = s_temp["id"].as_str().unwrap().to_owned();

    let mut both_done = false;
    for _ in 0..30 {
        let p_rec = c
            .call_raw(
                siopechat_protocol::Method::SCHEDULES_GET,
                serde_json::json!({ "id": pid }),
            )
            .await
            .unwrap();
        let t_rec = c
            .call_raw(
                siopechat_protocol::Method::SCHEDULES_GET,
                serde_json::json!({ "id": tid }),
            )
            .await
            .unwrap();
        if p_rec["last_status"].is_string() && t_rec["last_status"].is_string() {
            assert!(
                p_rec["chat_id"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty() && s != "__temp__"),
                "persistent schedule must save created chat_id for reuse: {p_rec}"
            );
            assert_eq!(t_rec["chat_id"].as_str(), Some("__temp__"));
            both_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        both_done,
        "scheduler daemon loop did not fire both schedules in time"
    );
    assert_eq!(
        c.list_chats(Some(&acc.key)).await.unwrap().items.len(),
        1,
        "only the persistent schedule chat should exist in SQLite"
    );
}

#[tokio::test]
async fn daemon_restart_persists_decrypted_accounts_settings_tags_and_schedules() {
    let dir = tempfile::tempdir().unwrap();
    let make_opts = || ConnectOptions {
        root: Some(dir.path().to_path_buf()),
        client_name: "restart-test".into(),
        client_version: "2.0.0".into(),
        daemon_bin: Some(daemon_bin()),
        candidate_daemon_version: None,
        auto_spawn: true,
        mock: true,
    };

    let c1 = SiopeClient::connect(make_opts()).await.unwrap();
    let pid1 = c1.server_hello().daemon_pid;
    let acc = c1
        .import_cookies(
            "chatgpt",
            Some("keep"),
            &[RawCookie {
                name: "__Secure-next-auth.session-token".into(),
                value: "tok-keep".into(),
                domain: "chatgpt.com".into(),
                path: "/".into(),
                expires_unix: 0,
                secure: true,
            }],
            None,
        )
        .await
        .unwrap();
    let chat = c1
        .create_chat(&acc.key, Some("Persisted Chat"), None, false)
        .await
        .unwrap();
    c1.call_raw(
        siopechat_protocol::Method::TAGS_SET,
        serde_json::json!({ "name": "work", "value": "blue" }),
    )
    .await
    .unwrap();
    c1.call_raw(
        siopechat_protocol::Method::SETTINGS_UPDATE,
        serde_json::json!({ "default_misfire_policy": "run_once" }),
    )
    .await
    .unwrap();
    let future = (chrono::Utc::now() + chrono::Duration::hours(2)).to_rfc3339();
    let sched = c1
        .call_raw(
            siopechat_protocol::Method::SCHEDULES_CREATE,
            serde_json::json!({
                "name": "survive-restart",
                "kind": "once",
                "expr": future,
                "account_key": acc.key,
                "prompt": "later"
            }),
        )
        .await
        .unwrap();
    let sched_id = sched["id"].as_str().unwrap().to_owned();
    drop(c1);

    // Explicitly terminate the first daemon via OS-portable process kill.
    #[cfg(unix)]
    {
        let _ = std::process::Command::new("kill")
            .arg("-TERM")
            .arg(pid1.to_string())
            .status();
    }
    #[cfg(windows)]
    {
        let _ = std::process::Command::new("taskkill")
            .args(["/PID", &pid1.to_string(), "/F"])
            .status();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    let c2 = SiopeClient::connect(make_opts()).await.unwrap();
    assert_ne!(c2.server_hello().daemon_pid, pid1);
    let ver = c2.verify_account(&acc.key).await.unwrap();
    assert_eq!(ver.account.key, acc.key);
    assert!(c2
        .list_chats(Some(&acc.key))
        .await
        .unwrap()
        .items
        .iter()
        .any(|ch| ch.id == chat.id));
    assert!(c2
        .list_tags()
        .await
        .unwrap()
        .iter()
        .any(|t| t.name == "work"));
    let st = c2
        .call_raw(
            siopechat_protocol::Method::SETTINGS_GET,
            serde_json::json!({}),
        )
        .await
        .unwrap();
    assert_eq!(st["default_misfire_policy"], "run_once");
    assert!(c2
        .list_schedules()
        .await
        .unwrap()
        .iter()
        .any(|s| s.id == sched_id));
}

#[tokio::test]
async fn daemon_audio_cancel_leaves_subsequent_session_clean() {
    let dir = tempfile::tempdir().unwrap();
    let opts = ConnectOptions {
        root: Some(dir.path().to_path_buf()),
        client_name: "audio-cancel-test".into(),
        client_version: "2.0.0".into(),
        daemon_bin: Some(daemon_bin()),
        candidate_daemon_version: None,
        auto_spawn: true,
        mock: true,
    };
    let c = SiopeClient::connect(opts).await.unwrap();
    let acc = c
        .import_cookies(
            "chatgpt",
            Some("aud_acc"),
            &[RawCookie {
                name: "__Secure-next-auth.session-token".into(),
                value: "tok-aud".into(),
                domain: "chatgpt.com".into(),
                path: "/".into(),
                expires_unix: 0,
                secure: true,
            }],
            None,
        )
        .await
        .unwrap();

    let (aid1, _rx1) = c.start_audio_session(&acc.key, 16000, 1).await.unwrap();
    c.push_audio_pcm(aid1, &[2u8; 320]).await.unwrap();
    c.call_raw(
        siopechat_protocol::Method::AUDIO_SESSION_CANCEL,
        serde_json::json!({ "stream_id": aid1 }),
    )
    .await
    .unwrap();

    let (aid2, mut rx2) = c.start_audio_session(&acc.key, 16000, 1).await.unwrap();
    c.push_audio_pcm(aid2, &[3u8; 480]).await.unwrap();
    c.finish_audio_session(aid2).await.unwrap();
    let mut final_text = String::new();
    while let Some(aev) = tokio::time::timeout(Duration::from_secs(2), rx2.recv())
        .await
        .expect("second audio session timed out")
    {
        if aev.is_final {
            final_text = aev.text;
            break;
        }
    }
    assert_eq!(final_text, "mock-dictated:480");
}
