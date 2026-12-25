//! Chat CRUD, sync_chat, windowed/filtered history, temp chats, branching, and project ownership.

use siopechat_protocol::{ErrorCode, MessageRecord, PartKind, PartRecord, Role};
use siopechat_tests_common::{open_fake_engine, sample_cookie};

#[tokio::test]
async fn chat_sync_window_filters_temp_branch_and_ownership() {
    let (_dir, engine, state) = open_fake_engine().await;
    let a1 = engine
        .accounts
        .import_cookies(
            "chatgpt",
            Some("one"),
            vec![sample_cookie("t1")],
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let a2 = engine
        .accounts
        .import_cookies(
            "gemini",
            Some("two"),
            vec![sample_cookie("t2")],
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();

    // Temp chat is never persisted to SQLite.
    let tmp = engine
        .chats
        .create(&a1.key, Some("Temp"), None, true)
        .await
        .unwrap();
    assert!(tmp.temporary);
    let page = engine
        .chats
        .list(Some(&a1.key), None, 0, None)
        .await
        .unwrap();
    assert!(page.items.is_empty());

    // Persistent chat + local messages + filtered windows.
    let chat = engine
        .chats
        .create(&a1.key, Some("Main"), None, false)
        .await
        .unwrap();
    engine
        .chats
        .bind_remote_id(&chat.id, "conv-1")
        .await
        .unwrap();

    let local_msgs: Vec<MessageRecord> = (0..6)
        .map(|i| MessageRecord {
            id: if i == 1 {
                uuid::Uuid::new_v4().to_string()
            } else {
                format!("m{i}")
            },
            chat_id: chat.id.clone(),
            ordinal: i,
            role: if i % 2 == 0 {
                Role::User
            } else {
                Role::Assistant
            },
            text: format!("message {i}"),
            parts: vec![PartRecord {
                id: format!("p{i}"),
                kind: PartKind::Text,
                text: format!("message {i}"),
                metadata: Default::default(),
            }],
            sources: vec![],
            artifacts: vec![],
            attachments: vec![],
            research: None,
            metrics: None,
            model: None,
            effort: None,
            actions: vec![],
            created_at: i as f64 + 1.0,
        })
        .collect();
    engine
        .chats
        .save_messages(&chat.id, &local_msgs)
        .await
        .unwrap();

    let mut patch = serde_json::Map::new();
    patch.insert("history_window_size".into(), 1.into());
    engine.settings.update(patch).await.unwrap();
    let window = engine
        .chats
        .get_messages_filtered(&chat.id, None, None, None, None, None, None, None)
        .await
        .unwrap();
    assert_eq!(window.messages, local_msgs[5..]);
    assert!(window.has_older);
    assert_eq!(
        engine
            .chats
            .get_messages(&chat.id, Some(3), None)
            .await
            .unwrap()
            .messages
            .len(),
        3
    );

    let tail = engine
        .chats
        .get_messages_filtered(&chat.id, None, None, Some(2), None, None, None, None)
        .await
        .unwrap();
    assert_eq!(tail.messages.len(), 2);
    assert!(tail.has_older);
    assert_eq!(tail.messages[0].ordinal, 4);

    let only_user = engine
        .chats
        .get_messages_filtered(
            &chat.id,
            None,
            None,
            None,
            Some(2),
            None,
            None,
            Some(&["user".into()]),
        )
        .await
        .unwrap();
    assert_eq!(only_user.messages.len(), 2);
    assert!(only_user.messages.iter().all(|m| m.role == Role::User));
    let bounded = engine
        .chats
        .get_messages_filtered(
            &chat.id,
            Some(1),
            Some(5),
            None,
            None,
            Some(1),
            Some(4),
            Some(&["UsEr".into()]),
        )
        .await
        .unwrap();
    assert_eq!(bounded.messages[0].ordinal, 4);
    assert!(bounded.has_older);

    // sync_chat merges remote messages while preserving existing local rows.
    state.remote_chat_json.lock().await.insert(
        "conv-1".into(),
        serde_json::json!({
            "id": "conv-1",
            "messages": [
                { "id": "m6", "ordinal": 6, "role": "assistant", "text": "message 1" }
            ]
        })
        .to_string(),
    );
    let mut events = engine.events.subscribe();
    assert!(engine.chats.sync_chat(&chat.id).await.unwrap());
    let synced = events.try_recv().unwrap();
    assert_eq!(synced.event_type, "chat.synced");
    assert_eq!(synced.data["messages_changed"], true);
    assert!(!engine.chats.sync_chat(&chat.id).await.unwrap());
    assert_eq!(
        engine.chats.get_all_messages(&chat.id).await.unwrap().len(),
        7
    );

    // Remote catalog IDs differ from the local draft ID even after binding.
    let mut remote = engine.chats.get_summary(&chat.id).await.unwrap();
    remote.id = format!("{}::conv-1", a1.key);
    state.remote_chats.lock().await.push(remote);
    engine.chats.sync_account(&a1.key).await.unwrap();
    assert_eq!(
        engine.chats.get_all_messages(&chat.id).await.unwrap().len(),
        7
    );
    assert_eq!(
        engine
            .chats
            .list(Some(&a1.key), None, 0, None)
            .await
            .unwrap()
            .items
            .len(),
        1
    );

    // Custom branch title.
    let branched = engine
        .chats
        .branch(&chat.id, "m2", Some("Custom Branch"))
        .await
        .unwrap();
    assert_eq!(branched.title, "Custom Branch");

    // Cross-account move_to_project is rejected.
    let p2 = engine
        .projects
        .create(&a2.key, "Other Account Proj", "", true)
        .await
        .unwrap();
    let mv_err = engine
        .chats
        .move_to_project(&chat.id, Some(&p2.id))
        .await
        .unwrap_err();
    assert_eq!(mv_err.code, ErrorCode::ValidationError);

    let mut foreign = local_msgs[0].clone();
    foreign.chat_id = branched.id.clone();
    let mut first = foreign.clone();
    first.id = "must-rollback".into();
    assert!(engine
        .chats
        .save_messages(&branched.id, &[first, foreign])
        .await
        .is_err());
    assert!(engine
        .chats
        .get_all_messages(&branched.id)
        .await
        .unwrap()
        .iter()
        .all(|m| m.id != "must-rollback"));
    assert_eq!(
        engine.chats.get_all_messages(&chat.id).await.unwrap().len(),
        7
    );
    engine.chats.get_summary(&chat.id).await.unwrap();
    engine.accounts.remove(&a1.key).await.unwrap();
    assert_eq!(
        engine.chats.get_summary(&tmp.id).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert_eq!(
        engine.chats.get_summary(&chat.id).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    engine.shutdown().await;
}
