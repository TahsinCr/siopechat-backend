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

    engine.shutdown().await;
}
