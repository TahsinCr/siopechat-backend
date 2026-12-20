//! Project CRUD, instructions, attachments, and account sync.

use siopechat_tests_common::{open_fake_engine, sample_cookie};

#[tokio::test]
async fn project_crud_instructions_attachments_and_sync() {
    let (dir, engine, _state) = open_fake_engine().await;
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

    let proj = engine
        .projects
        .create(&acc.key, "Alpha", "Initial instructions", false)
        .await
        .unwrap();
    assert!(proj.project_only());

    let renamed = engine.projects.rename(&proj.id, "Alpha v2").await.unwrap();
    assert_eq!(renamed.name, "Alpha v2");

    let updated = engine
        .projects
        .set_instructions(&proj.id, "Be concise")
        .await
        .unwrap();
    assert_eq!(updated.instructions, "Be concise");

    let file = dir.path().join("spec.md");
    std::fs::write(&file, "# Spec").unwrap();
    let att = engine
        .projects
        .add_attachment(&proj.id, file.to_str().unwrap())
        .await
        .unwrap();
    assert_eq!(att.name, "spec.md");
    assert_eq!(
        engine
            .projects
            .list_attachments(&proj.id)
            .await
            .unwrap()
            .len(),
        1
    );

    engine
        .projects
        .delete_attachment(&proj.id, &att.id)
        .await
        .unwrap();
    assert!(engine
        .projects
        .list_attachments(&proj.id)
        .await
        .unwrap()
        .is_empty());

    let synced = engine.projects.sync_account(&acc.key).await.unwrap();
    assert_eq!(synced.len(), 1);

    engine.projects.delete(&proj.id).await.unwrap();
    assert!(engine
        .projects
        .list(&acc.key, false)
        .await
        .unwrap()
        .is_empty());

    engine.shutdown().await;
}
