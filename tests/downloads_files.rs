//! Artifact/attachment downloads, filename collision safety, confined preview, and chat export.

use std::path::Path;

use siopechat_protocol::{
    ArtifactRecord, ErrorCode, ExportFormat, MessageRecord, PartKind, PartRecord, Role,
    UserAttachmentRecord,
};
use siopechat_tests_common::{open_fake_engine, sample_cookie};

#[tokio::test]
async fn downloads_attachments_confined_preview_and_unique_exports() {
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
        .create(&acc.key, Some("Report"), None, false)
        .await
        .unwrap();
    engine
        .chats
        .bind_remote_id(&chat.id, "conv-dl")
        .await
        .unwrap();

    state.remote_resources.lock().await.insert(
        "res://report".into(),
        (
            b"hello world turkish \xc4\xb0stanbul".to_vec(),
            "text/plain".into(),
        ),
    );
    state.remote_resources.lock().await.insert(
        "att-1".into(),
        (b"attachment-bytes".to_vec(), "text/plain".into()),
    );

    let msg = MessageRecord {
        id: "m-dl".into(),
        chat_id: chat.id.clone(),
        ordinal: 0,
        role: Role::Assistant,
        text: "See attached".into(),
        parts: vec![PartRecord {
            id: "p0".into(),
            kind: PartKind::Text,
            text: "See attached".into(),
            metadata: Default::default(),
        }],
        sources: vec![],
        artifacts: vec![ArtifactRecord {
            id: "art-1".into(),
            kind: "file".into(),
            name: "report.txt".into(),
            mime_type: "text/plain".into(),
            size_bytes: None,
            download_url: Some("res://report".into()),
            local_path: None,
            has_inline_content: false,
            title: Some("Sales Report".into()),
            width: None,
            height: None,
        }],
        attachments: vec![UserAttachmentRecord {
            id: "att-1".into(),
            name: "notes.txt".into(),
            local_path: None,
            mime_type: "text/plain".into(),
            size_bytes: Some(16),
        }],
        research: None,
        metrics: None,
        model: None,
        effort: None,
        actions: vec![],
        created_at: 1.0,
    };
    engine.chats.save_messages(&chat.id, &[msg]).await.unwrap();

    // Artifact download + collision generates unique filename.
    let d1 = engine
        .downloads
        .download_artifact(&chat.id, "art-1", None)
        .await
        .unwrap();
    let d2 = engine
        .downloads
        .download_artifact(&chat.id, "art-1", None)
        .await
        .unwrap();
    assert_ne!(d1.path, d2.path);
    assert!(Path::new(&d1.path).exists());
    assert!(Path::new(&d2.path).exists());

    // Attachment listing & download.
    let atts = engine
        .downloads
        .list_chat_attachments(&chat.id)
        .await
        .unwrap();
    assert_eq!(atts.len(), 1);
    let dl_att = engine
        .downloads
        .download_user_attachment(&chat.id, "att-1", None)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dl_att.path).unwrap(), b"attachment-bytes");

    // Filtered list.
    assert_eq!(
        engine
            .downloads
            .list(Some(&acc.key), Some(&chat.id), 20)
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        engine
            .downloads
            .list(Some("other:acc"), None, 20)
            .await
            .unwrap()
            .len(),
        0
    );

    // UTF-8 safe preview truncation.
    let preview = engine
        .downloads
        .read_preview(Path::new(&d1.path), 21)
        .await
        .unwrap();
    assert!(preview.truncated);
    assert!(!preview.is_binary);

    // Binary preview detection.
    let bin_path = engine.paths.downloads_dir.join("blob.bin");
    std::fs::write(&bin_path, [0u8, 1, 2, 3]).unwrap();
    let bin_prev = engine.downloads.read_preview(&bin_path, 64).await.unwrap();
    assert!(bin_prev.is_binary);

    // Path confinement rejects files outside downloads/artifacts dirs.
    let outside = dir.path().join("secret.txt");
    std::fs::write(&outside, b"top-secret").unwrap();
    let err = engine
        .downloads
        .read_preview(&outside, 64)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::StorageError);

    // Unique export_chat filenames on repeated calls.
    let e1 = engine
        .downloads
        .export_chat(&chat.id, ExportFormat::Markdown, None)
        .await
        .unwrap();
    let e2 = engine
        .downloads
        .export_chat(&chat.id, ExportFormat::Markdown, None)
        .await
        .unwrap();
    assert_ne!(e1, e2);
    let reserved = engine
        .downloads
        .export_chat(&chat.id, ExportFormat::Markdown, Some("CoM1.md"))
        .await
        .unwrap();
    assert!(reserved.ends_with("_CoM1.md"));
    let mut exports = tokio::task::JoinSet::new();
    for _ in 0..32 {
        let downloads = engine.downloads.clone();
        let id = chat.id.clone();
        exports.spawn(async move {
            downloads
                .export_chat(&id, ExportFormat::Markdown, Some("same.md"))
                .await
                .unwrap()
        });
    }
    let mut paths = std::collections::HashSet::new();
    while let Some(result) = exports.join_next().await {
        let path = result.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), std::fs::read(&e1).unwrap());
        assert!(paths.insert(path));
    }
    assert_eq!(paths.len(), 32);
    let large = engine.paths.downloads_dir.join("large.txt");
    let file = std::fs::File::create(&large).unwrap();
    file.set_len(16 * 1024 * 1024).unwrap();
    let preview = engine.downloads.read_preview(&large, 64).await.unwrap();
    assert!(preview.is_binary && preview.truncated);
    assert_eq!(preview.size_bytes, 16 * 1024 * 1024);

    // Remove with delete_file=true removes file from disk.
    assert!(engine.downloads.remove(&d1.id, true).await.unwrap());
    assert!(!Path::new(&d1.path).exists());

    engine.shutdown().await;
}
