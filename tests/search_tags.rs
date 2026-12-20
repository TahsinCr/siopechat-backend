//! 5-scope search, chat_id filter, Turkish case folding, wildcard safety, and tags CRUD.

use siopechat_protocol::{
    ArtifactRecord, MessageRecord, PartKind, PartRecord, Role, SearchResultKind, SearchScope,
    SourceRecord,
};
use siopechat_tests_common::{open_fake_engine, sample_cookie};

#[tokio::test]
async fn five_scope_search_turkish_folding_and_tags_crud() {
    let (_dir, engine, _state) = open_fake_engine().await;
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
        .create(&acc.key, Some("İstanbul Planı"), None, false)
        .await
        .unwrap();
    let c2 = engine
        .chats
        .create(&acc.key, Some("Diğer Sohbet"), None, false)
        .await
        .unwrap();
    engine
        .projects
        .create(&acc.key, "Işık Projesi", "özel talimat", true)
        .await
        .unwrap();

    let msg = MessageRecord {
        id: "m-search".into(),
        chat_id: c1.id.clone(),
        ordinal: 0,
        role: Role::Assistant,
        text: "100%_literal şifre analizi".into(),
        parts: vec![PartRecord {
            id: "p0".into(),
            kind: PartKind::Text,
            text: "100%_literal şifre analizi".into(),
            metadata: Default::default(),
        }],
        sources: vec![SourceRecord {
            id: "src-1".into(),
            url: "https://rust-lang.org".into(),
            title: "Rust Dili Kaynağı".into(),
            snippet: "güvenli sistem programlama".into(),
            kind: "web".into(),
            cited: true,
        }],
        artifacts: vec![ArtifactRecord {
            id: "art-1".into(),
            kind: "code".into(),
            name: "rapor_özeti.md".into(),
            mime_type: "text/markdown".into(),
            size_bytes: Some(12),
            download_url: None,
            local_path: None,
            has_inline_content: false,
            title: Some("Aylık Çıktı".into()),
            width: None,
            height: None,
        }],
        attachments: vec![],
        research: None,
        metrics: None,
        model: None,
        effort: None,
        actions: vec![],
        created_at: 10.0,
    };
    engine.chats.save_messages(&c1.id, &[msg]).await.unwrap();

    // Turkish folding across chats, projects, messages, artifacts, sources.
    assert!(engine
        .search
        .query("istanbul", SearchScope::Chats, None, None, 10)
        .await
        .unwrap()
        .iter()
        .any(|r| r.kind == SearchResultKind::Chat && r.id == c1.id));
    assert!(engine
        .search
        .query("isik", SearchScope::Projects, None, None, 10)
        .await
        .unwrap()
        .iter()
        .any(|r| r.kind == SearchResultKind::Project));
    assert!(engine
        .search
        .query(
            "aylik cikti",
            SearchScope::Artifacts,
            None,
            Some(&c1.id),
            10
        )
        .await
        .unwrap()
        .iter()
        .any(|r| r.kind == SearchResultKind::Artifact));
    assert!(engine
        .search
        .query("rust dili", SearchScope::Sources, None, Some(&c1.id), 10)
        .await
        .unwrap()
        .iter()
        .any(|r| r.kind == SearchResultKind::Source));

    // chat_id filter excludes other chats.
    assert!(engine
        .search
        .query("sifre", SearchScope::Messages, None, Some(&c2.id), 10)
        .await
        .unwrap()
        .is_empty());
    // Literal %_ must match literally, not act as LIKE wildcard.
    assert_eq!(
        engine
            .search
            .query(
                "100%_literal",
                SearchScope::Messages,
                None,
                Some(&c1.id),
                10
            )
            .await
            .unwrap()
            .len(),
        1
    );

    // Tags CRUD.
    engine.tags.set("tone", "concise").await.unwrap();
    assert_eq!(
        engine.tags.get("tone").await.unwrap().unwrap().value,
        "concise"
    );
    assert_eq!(engine.tags.list().await.unwrap().len(), 1);
    assert!(engine.tags.delete("tone").await.unwrap());
    assert!(engine.tags.get("tone").await.unwrap().is_none());

    engine.shutdown().await;
}
