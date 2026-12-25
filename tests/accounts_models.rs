//! Account dedupe, cookie files, credentials rotation, disabled guard, and model cache TTL.

use std::sync::atomic::Ordering;

use siopechat_protocol::ErrorCode;
use siopechat_tests_common::{open_fake_engine, sample_cookie};

#[tokio::test]
async fn account_dedupe_cookie_file_disabled_guard_and_model_cache() {
    let (dir, engine, state) = open_fake_engine().await;
    let mut ev_rx = engine.events.subscribe();

    let acc = engine
        .accounts
        .import_cookies(
            "chatgpt",
            Some("main"),
            vec![sample_cookie("tok-1")],
            Some("cookies"),
            None,
            None,
            Some("req-1"),
        )
        .await
        .unwrap();
    assert_eq!(acc.key, "chatgpt:main");
    assert!(!acc.capabilities.is_empty());

    // Distinct cookie with colliding label gets a disambiguated key instead of overwriting.
    let second = engine
        .accounts
        .import_cookies(
            "chatgpt",
            Some("main"),
            vec![sample_cookie("tok-distinct")],
            Some("cookies"),
            None,
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(second.key, "chatgpt:main-2");
    engine.accounts.remove(&second.key).await.unwrap();

    // Duplicate session without idempotency key returns DuplicateSession pointing at existing key.
    let err = engine
        .accounts
        .import_cookies(
            "chatgpt",
            Some("second"),
            vec![sample_cookie("tok-1")],
            Some("cookies"),
            None,
            None,
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::DuplicateSession);
    assert_eq!(err.existing_account_key.as_deref(), Some("chatgpt:main"));

    // Broadcast event must never expose cookie values.
    let ev = ev_rx.recv().await.unwrap();
    assert_eq!(ev.event_type, "account.added");
    let ev_json = serde_json::to_string(&ev).unwrap();
    assert!(!ev_json.contains("tok-1"));

    // Cookie file import (name->value JSON object format).
    let cookie_file = dir.path().join("gemini_cookies.json");
    std::fs::write(&cookie_file, r#"{"__Secure-1PSID":"gem-tok-99"}"#).unwrap();
    let gem = engine
        .accounts
        .import_cookie_file("gemini", cookie_file.to_str().unwrap(), Some("work"))
        .await
        .unwrap();
    assert_eq!(gem.key, "gemini:work");

    // Model cache hits on repeat list, refreshes on force_refresh=true.
    let models = engine
        .models
        .list(&acc.key, false, false, false)
        .await
        .unwrap();
    assert_eq!(models.len(), 2);
    assert_eq!(state.models_calls.load(Ordering::Relaxed), 1);
    let temp = engine
        .models
        .list(&acc.key, false, true, false)
        .await
        .unwrap();
    assert_eq!(temp.len(), 1);
    assert_eq!(temp[0].id, "fast-1");
    assert_eq!(state.models_calls.load(Ordering::Relaxed), 1);
    engine
        .models
        .list(&acc.key, true, false, false)
        .await
        .unwrap();
    assert_eq!(state.models_calls.load(Ordering::Relaxed), 2);

    engine.models.clear_cache().await;
    engine
        .db
        .query(|db| db.execute("UPDATE model_cache SET updated_at = 1", []))
        .await
        .unwrap();
    engine
        .models
        .list(&acc.key, false, false, false)
        .await
        .unwrap();
    assert_eq!(state.models_calls.load(Ordering::Relaxed), 3);

    // Credentials rotation updates cleanly; verify returns VerifyAccountResult.
    let rotated = engine
        .accounts
        .update_credentials(&acc.key, vec![sample_cookie("tok-2")])
        .await
        .unwrap();
    assert!(rotated.authenticated);
    engine
        .models
        .list(&acc.key, false, false, false)
        .await
        .unwrap();
    assert_eq!(state.models_calls.load(Ordering::Relaxed), 4);
    let ver = engine.accounts.verify(&acc.key).await.unwrap();
    assert_eq!(ver.account.key, acc.key);

    // Disabling an account blocks opening provider sessions.
    engine.accounts.set_enabled(&acc.key, false).await.unwrap();
    let dis_err = engine.accounts.session_for(&acc.key).await.err().unwrap();
    assert_eq!(dis_err.code, ErrorCode::ValidationError);

    engine.accounts.remove(&acc.key).await.unwrap();
    assert!(engine
        .models
        .list(&acc.key, false, false, false)
        .await
        .is_err());
    let failed = engine.sync_account(&acc.key).await;
    assert_eq!(failed.errors.len(), 3);
    assert_eq!(failed.errors["chats"], ErrorCode::NotFound);
    let import = || {
        engine.accounts.import_cookies(
            "chatgpt",
            Some("concurrent"),
            vec![sample_cookie("concurrent")],
            None,
            None,
            None,
            Some("parallel-request"),
        )
    };
    let (first, second) = tokio::join!(import(), import());
    assert_eq!(first.unwrap().key, second.unwrap().key);
    engine.shutdown().await;
}

#[tokio::test]
async fn cold_accounts_list_matches_webai_capability_names() {
    let (_dir, engine, _state) = open_fake_engine().await;
    for provider in ["chatgpt", "claude", "gemini", "grok"] {
        engine
            .accounts
            .import_cookies(
                provider,
                Some(provider),
                vec![sample_cookie(&format!("tok-{provider}"))],
                Some("cookies"),
                None,
                None,
                None,
            )
            .await
            .unwrap();
    }

    // List before opening any provider session so AccountService::enrich uses cold defaults.
    let listed = engine.accounts.list().await.unwrap();
    let by_provider: std::collections::HashMap<_, _> = listed
        .into_iter()
        .map(|a| (a.provider, a.capabilities))
        .collect();

    for provider in ["chatgpt", "claude", "gemini", "grok"] {
        let caps = &by_provider[provider];
        for req in [
            "chat",
            "temporary",
            "history",
            "rename",
            "delete",
            "auth",
            "attachments",
            "resources",
            "projects",
            "project_create",
            "project_update",
            "project_delete",
            "models",
            "message_edit",
            "message_retry",
            "web_search",
            "transcribe",
            "temporary_multi_turn",
        ] {
            assert!(
                caps.iter().any(|c| c == req),
                "{provider} missing cold capability {req}"
            );
        }
        assert!(
            !caps
                .iter()
                .any(|c| c == "streaming" || c == "move_to_project"),
            "{provider} contains stale capability names: {caps:?}"
        );
    }

    assert!(by_provider["chatgpt"]
        .iter()
        .any(|c| c == "project_membership"));
    assert!(by_provider["claude"]
        .iter()
        .any(|c| c == "project_membership"));
    assert!(by_provider["grok"]
        .iter()
        .any(|c| c == "project_membership"));
    assert!(!by_provider["gemini"]
        .iter()
        .any(|c| c == "project_membership"));

    assert!(by_provider["chatgpt"].iter().any(|c| c == "effort"));
    assert!(by_provider["claude"].iter().any(|c| c == "effort"));
    assert!(by_provider["gemini"].iter().any(|c| c == "effort"));
    assert!(!by_provider["grok"].iter().any(|c| c == "effort"));

    engine.shutdown().await;
}

#[tokio::test]
async fn deleted_account_cannot_be_replayed_from_import_cache() {
    let (_dir, engine, _) = open_fake_engine().await;
    let import = || {
        engine.accounts.import_cookies(
            "chatgpt",
            Some("main"),
            vec![sample_cookie("tok")],
            None,
            None,
            None,
            Some("same-request"),
        )
    };
    let acc = import().await.unwrap();
    assert_eq!(import().await.unwrap().key, acc.key);
    engine.accounts.remove(&acc.key).await.unwrap();
    let restored = import().await.unwrap();
    assert_eq!(engine.accounts.list().await.unwrap()[0].key, restored.key);
}
