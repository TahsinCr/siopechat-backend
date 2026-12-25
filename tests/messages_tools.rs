//! Parallel streaming, empty TextEnd preservation, sources, metrics, and Deep Research lifecycle.

use std::sync::atomic::Ordering;

use siopechat_protocol::StreamEventKind;
use siopechat_tests_common::{open_fake_engine, sample_cookie};

#[tokio::test]
async fn parallel_streams_empty_text_end_sources_and_research_lifecycle() {
    let (_dir, engine, state) = open_fake_engine().await;
    *state.emit_empty_text_end.lock().await = true;

    let acc = engine
        .accounts
        .import_cookies(
            "chatgpt",
            Some("main"),
            vec![sample_cookie("tok")],
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let c1 = engine
        .chats
        .create(&acc.key, Some("One"), None, false)
        .await
        .unwrap();
    let c2 = engine
        .chats
        .create(&acc.key, Some("Two"), None, false)
        .await
        .unwrap();

    let (_s1, mut r1) = engine
        .messages
        .start_send(
            c1.id.clone(),
            "alpha".into(),
            Some("fast-1".into()),
            None,
            None,
            None,
            None,
            vec![],
            None,
        )
        .await
        .unwrap();
    let (_s2, mut r2) = engine
        .messages
        .start_send(
            c2.id.clone(),
            "beta".into(),
            Some("fast-1".into()),
            None,
            None,
            None,
            None,
            vec![],
            None,
        )
        .await
        .unwrap();

    let mut msg1 = None;
    while let Ok(chunk) = r1.recv().await {
        if chunk.update.kind == StreamEventKind::Completed {
            msg1 = chunk.update.message;
        }
        if chunk.done {
            break;
        }
    }
    let mut msg2 = None;
    while let Ok(chunk) = r2.recv().await {
        if chunk.update.kind == StreamEventKind::Completed {
            msg2 = chunk.update.message;
        }
        if chunk.done {
            break;
        }
    }

    let m1 = msg1.expect("c1 completed");
    let m2 = msg2.expect("c2 completed");
    assert_eq!(m1.text, "reply:alpha");
    assert_eq!(m2.text, "reply:beta");
    assert_eq!(m1.sources.len(), 1);
    assert!(m1.metrics.as_ref().unwrap().token_count > 0);
    assert!(m1.parts.iter().any(|p| p.text == "thinking..."));

    // Deep Research: start -> wait (polls until completed) -> cancel.
    let started = engine
        .messages
        .research_action(&c1.id, &m1.id, "start", None)
        .await
        .unwrap();
    assert_eq!(started.status, "waiting_for_approval");
    assert_eq!(started.session_id.as_deref(), Some("rs-1"));

    for (cid, action, timeout, code) in [
        (
            &c2.id,
            "status",
            None,
            siopechat_protocol::ErrorCode::NotFound,
        ),
        (
            &c1.id,
            "wait",
            Some(f64::MAX),
            siopechat_protocol::ErrorCode::ValidationError,
        ),
    ] {
        assert_eq!(
            engine
                .messages
                .research_action(cid, &m1.id, action, timeout)
                .await
                .unwrap_err()
                .code,
            code
        );
    }

    let done = engine
        .messages
        .research_action(&c1.id, &m1.id, "wait", Some(5.0))
        .await
        .unwrap();
    assert_eq!(done.status, "completed");
    assert!(state.research_polls.load(Ordering::Relaxed) >= 2);

    let paused = engine
        .messages
        .research_action(&c1.id, &m1.id, "pause", None)
        .await
        .unwrap();
    assert_eq!(paused.status, "paused");

    let cancelled = engine
        .messages
        .research_action(&c1.id, &m1.id, "cancel", None)
        .await
        .unwrap();
    assert_eq!(cancelled.status, "cancelled");
    assert_eq!(state.research_cancelled.load(Ordering::Relaxed), 1);

    let history = engine.chats.get_all_messages(&c1.id).await.unwrap();
    let saved = history.iter().find(|m| m.id == m1.id).unwrap();
    assert_eq!(saved.research.as_ref(), Some(&cancelled));
    assert_eq!(saved.sources, m1.sources);
    assert_eq!(saved.text, m1.text);

    engine.shutdown().await;
}

#[tokio::test]
async fn user_attachments_persist_on_send_and_edit_replaces_turn() {
    let (dir, engine, state) = open_fake_engine().await;
    let acc = engine
        .accounts
        .import_cookies(
            "chatgpt",
            Some("main"),
            vec![sample_cookie("tok")],
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let chat = engine
        .chats
        .create(&acc.key, Some("Attachments"), None, false)
        .await
        .unwrap();

    let doc_path = dir.path().join("notes.pdf");
    std::fs::write(&doc_path, b"%PDF-1.4 sample").unwrap();

    let (_s1, mut r1) = engine
        .messages
        .start_send(
            chat.id.clone(),
            "summarize this".into(),
            Some("fast-1".into()),
            None,
            None,
            None,
            None,
            vec![doc_path.to_string_lossy().into_owned()],
            None,
        )
        .await
        .unwrap();
    while let Ok(chunk) = r1.recv().await {
        if chunk.done {
            break;
        }
    }

    let listed = engine
        .downloads
        .list_chat_attachments(&chat.id)
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].name, "notes.pdf");
    assert_eq!(listed[0].mime_type, "application/pdf");
    assert_eq!(listed[0].size_bytes, Some(15));

    let msgs = engine.chats.get_all_messages(&chat.id).await.unwrap();
    assert_eq!(msgs.len(), 2);
    let user_msg_id = msgs[0].id.clone();

    // Edit replaces the target user turn and truncates prior assistant reply instead of duplicating.
    let (_s2, mut r2) = engine
        .messages
        .start_send(
            chat.id.clone(),
            "updated prompt".into(),
            Some("fast-1".into()),
            None,
            None,
            Some("edit".into()),
            Some(user_msg_id.clone()),
            vec![],
            None,
        )
        .await
        .unwrap();
    while let Ok(chunk) = r2.recv().await {
        if chunk.done {
            break;
        }
    }

    let after_edit = engine.chats.get_all_messages(&chat.id).await.unwrap();
    assert_eq!(after_edit.len(), 2);
    assert_eq!(after_edit[0].id, user_msg_id);
    assert_eq!(after_edit[0].text, "updated prompt");
    assert_eq!(after_edit[1].text, "reply:updated prompt");

    let other = engine
        .chats
        .create(&acc.key, Some("Other"), None, false)
        .await
        .unwrap();
    for (cid, mid) in [(&other.id, &user_msg_id), (&chat.id, &after_edit[1].id)] {
        let result = engine
            .messages
            .start_send(
                cid.clone(),
                "invalid edit".into(),
                None,
                None,
                None,
                Some("edit".into()),
                Some(mid.clone()),
                vec![],
                None,
            )
            .await;
        assert!(matches!(result,Err(e) if e.code==siopechat_protocol::ErrorCode::ValidationError));
    }
    assert_eq!(
        engine.chats.get_all_messages(&chat.id).await.unwrap(),
        after_edit
    );
    assert!(engine
        .chats
        .get_all_messages(&other.id)
        .await
        .unwrap()
        .is_empty());

    for (action, target) in [("edit", &user_msg_id), ("retry", &after_edit[1].id)] {
        *state.fail_send.lock().await = Some(siopechat_protocol::RpcError::new(
            siopechat_protocol::ErrorCode::BackendError,
            "offline",
        ));
        let (_, mut rx) = engine
            .messages
            .start_send(
                chat.id.clone(),
                "failed".into(),
                None,
                None,
                None,
                Some(action.into()),
                Some(target.clone()),
                vec![],
                None,
            )
            .await
            .unwrap();
        let chunk = rx.recv().await.unwrap();
        assert!(chunk.done);
        assert_eq!(engine.messages.active_count().await, 0);
        assert_eq!(chunk.update.kind, StreamEventKind::Error);
        assert_eq!(
            engine.chats.get_all_messages(&chat.id).await.unwrap(),
            after_edit
        );
    }
    let retry = |cid: String, mid: String| {
        engine.messages.start_send(
            cid,
            String::new(),
            None,
            None,
            None,
            Some("retry".into()),
            Some(mid),
            vec![],
            None,
        )
    };
    for (cid, mid) in [
        (&other.id, &after_edit[1].id),
        (&chat.id, &user_msg_id),
        (&chat.id, &"missing".to_owned()),
    ] {
        assert!(
            matches!(retry(cid.clone(), mid.clone()).await, Err(e) if e.code == siopechat_protocol::ErrorCode::ValidationError)
        );
    }
    let mut later = after_edit[0].clone();
    later.ordinal = 2;
    later.id = "later".into();
    engine
        .chats
        .save_messages(&chat.id, &[later])
        .await
        .unwrap();
    let (_, mut retry_rx) = retry(chat.id.clone(), after_edit[1].id.clone())
        .await
        .unwrap();
    loop {
        let chunk = retry_rx.recv().await.unwrap();
        if chunk.done {
            assert_eq!(chunk.update.message.unwrap().ordinal, 1);
            break;
        }
    }
    let history = engine.chats.get_all_messages(&chat.id).await.unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0], after_edit[0]);
    assert_eq!(history[1].ordinal, 1);

    // Pre-stream validation rejects unknown tool names without allocating a stream.
    let bad_tool = engine
        .messages
        .start_send(
            chat.id.clone(),
            "hello".into(),
            Some("fast-1".into()),
            None,
            Some("nonexistent_tool".into()),
            None,
            None,
            vec![],
            None,
        )
        .await;
    assert!(bad_tool.is_err());

    engine.shutdown().await;
}
