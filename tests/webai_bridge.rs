//! Offline end-to-end tests exercising the real `webai.rs -> webai-provider` bridge
//! against an in-process `127.0.0.1` loopback HTTP server (0 remote requests).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use siopechat_backend::provider::WebAiProviderBackend;
use siopechat_backend::SiopeEngine;
use siopechat_protocol::{ErrorCode, RawCookie};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Clone)]
struct MockReply {
    status: u16,
    reason: &'static str,
    extra_headers: Vec<(&'static str, String)>,
    body: String,
}

impl MockReply {
    fn json(status: u16, reason: &'static str, body: serde_json::Value) -> Self {
        Self {
            status,
            reason,
            extra_headers: vec![("Content-Type", "application/json".into())],
            body: body.to_string(),
        }
    }
}

struct LoopbackServer {
    origin: String,
    routes: Arc<Mutex<HashMap<String, MockReply>>>,
    task: tokio::task::JoinHandle<()>,
}

impl LoopbackServer {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let routes = Arc::new(Mutex::new(HashMap::<String, MockReply>::new()));
        let routes_bg = Arc::clone(&routes);

        let task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let routes_conn = Arc::clone(&routes_bg);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    let n = match sock.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    let head = String::from_utf8_lossy(&buf[..n]);
                    let first = head.lines().next().unwrap_or("");
                    let mut parts = first.split_whitespace();
                    let _method = parts.next().unwrap_or("GET");
                    let raw_path = parts.next().unwrap_or("/");
                    let path = raw_path.split('?').next().unwrap_or(raw_path);

                    let reply = routes_conn
                        .lock()
                        .unwrap()
                        .get(path)
                        .cloned()
                        .unwrap_or_else(|| {
                            MockReply::json(
                                404,
                                "Not Found",
                                serde_json::json!({"detail": "missing"}),
                            )
                        });

                    let mut resp = format!(
                        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
                        reply.status,
                        reply.reason,
                        reply.body.len()
                    );
                    for (k, v) in &reply.extra_headers {
                        resp.push_str(&format!("{k}: {v}\r\n"));
                    }
                    resp.push_str("\r\n");
                    resp.push_str(&reply.body);
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });

        Self {
            origin: format!("http://{addr}"),
            routes,
            task,
        }
    }

    fn set(&self, path: &str, reply: MockReply) {
        self.routes.lock().unwrap().insert(path.to_owned(), reply);
    }
}

impl Drop for LoopbackServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn chatgpt_cookie() -> RawCookie {
    RawCookie {
        name: "__Secure-next-auth.session-token".into(),
        value: "bridge-loopback-dummy-token".into(),
        domain: "chatgpt.com".into(),
        path: "/".into(),
        expires_unix: 0,
        secure: true,
    }
}

#[tokio::test]
async fn loopback_guard_rejects_remote_origins() {
    let err = WebAiProviderBackend::with_loopback_origin("https://chatgpt.com")
        .err()
        .expect("must reject remote origin");
    assert_eq!(err.code, ErrorCode::ValidationError);
}

#[tokio::test]
async fn webai_bridge_maps_errors_filters_chatgpt_mapping_and_falls_back_attachments() {
    let srv = LoopbackServer::start().await;

    // Bootstrap / session auth endpoints used by ChatGPT open/verify.
    srv.set(
        "/api/auth/session",
        MockReply::json(
            200,
            "OK",
            serde_json::json!({
                "accessToken": "dummy-access-token",
                "user": { "id": "u1", "email": "bridge@example.com", "name": "Bridge" }
            }),
        ),
    );
    srv.set(
        "/backend-api/me",
        MockReply::json(
            200,
            "OK",
            serde_json::json!({ "id": "u1", "email": "bridge@example.com", "name": "Bridge" }),
        ),
    );
    srv.set(
        "/backend-api/accounts/check/v4-2023-04-27",
        MockReply::json(
            200,
            "OK",
            serde_json::json!({
                "accounts": {
                    "default": {
                        "account": { "account_id": "acc1", "plan_type": "plus" },
                        "features": []
                    }
                }
            }),
        ),
    );
    srv.set(
        "/backend-api/models",
        MockReply::json(
            200,
            "OK",
            serde_json::json!({
                "models": [
                    { "slug": "gpt-4o", "title": "GPT-4o", "max_tokens": 128000 }
                ]
            }),
        ),
    );

    // 1) ChatGPT project sidebar + attachment 404 fallback through real webai.rs -> webai-provider.
    srv.set(
        "/backend-api/gizmos/snorlax/sidebar",
        MockReply::json(
            200,
            "OK",
            serde_json::json!({
                "items": [
                    {
                        "gizmo": {
                            "gizmo": {
                                "id": "proj_fb",
                                "display": { "name": "Fallback Project", "description": "desc" },
                                "instructions": "inst"
                            }
                        }
                    }
                ],
                "cursor": null
            }),
        ),
    );
    srv.set(
        "/backend-api/gizmos/proj_fb/files",
        MockReply::json(
            404,
            "Not Found",
            serde_json::json!({"detail": "no files endpoint"}),
        ),
    );
    srv.set(
        "/backend-api/gizmos/proj_fb",
        MockReply::json(
            200,
            "OK",
            serde_json::json!({
                "gizmo": {
                    "id": "proj_fb",
                    "display": { "name": "Fallback Project", "description": "desc" },
                    "instructions": "inst"
                },
                "files": [
                    { "id": "file_fb_1", "name": "doc.txt", "mime_type": "text/plain", "size": 12 }
                ]
            }),
        ),
    );

    // 2) ChatGPT mapping sync with internal/hidden tool-call nodes.
    srv.set(
        "/backend-api/conversation/conv-bridge",
        MockReply::json(
            200,
            "OK",
            serde_json::json!({
                "id": "conv-bridge",
                "title": "Bridge Chat",
                "current_node": "n-final",
                "mapping": {
                    "n-user": {
                        "id": "n-user",
                        "parent": null,
                        "message": {
                            "id": "m-user",
                            "author": { "role": "user" },
                            "content": { "content_type": "text", "parts": ["hello"] },
                            "recipient": "all",
                            "create_time": 100.0
                        }
                    },
                    "n-tool": {
                        "id": "n-tool",
                        "parent": "n-user",
                        "message": {
                            "id": "m-tool",
                            "author": { "role": "assistant" },
                            "content": { "content_type": "code", "text": "{\"cmd\":\"search\"}" },
                            "recipient": "web",
                            "create_time": 101.0
                        }
                    },
                    "n-hidden": {
                        "id": "n-hidden",
                        "parent": "n-tool",
                        "message": {
                            "id": "m-hidden",
                            "author": { "role": "assistant" },
                            "content": { "content_type": "text", "parts": ["internal thought"] },
                            "recipient": "all",
                            "channel": "analysis",
                            "metadata": { "is_visually_hidden_from_conversation": true },
                            "create_time": 102.0
                        }
                    },
                    "n-final": {
                        "id": "n-final",
                        "parent": "n-hidden",
                        "message": {
                            "id": "m-final",
                            "author": { "role": "assistant" },
                            "content": { "content_type": "text", "parts": ["visible reply"] },
                            "recipient": "all",
                            "create_time": 103.0
                        }
                    }
                }
            }),
        ),
    );

    // 3) Synthetic error taxonomy routes.
    srv.set(
        "/backend-api/gizmos/err_429",
        MockReply {
            status: 429,
            reason: "Too Many Requests",
            extra_headers: vec![
                ("Content-Type", "application/json".into()),
                ("Retry-After", "3".into()),
            ],
            body: serde_json::json!({"detail": "rate limited"}).to_string(),
        },
    );
    srv.set(
        "/backend-api/gizmos/err_404",
        MockReply::json(404, "Not Found", serde_json::json!({"detail": "not found"})),
    );
    srv.set(
        "/backend-api/gizmos/err_401",
        MockReply::json(
            401,
            "Unauthorized",
            serde_json::json!({"detail": "expired"}),
        ),
    );

    let dir = tempfile::tempdir().unwrap();
    let backend = WebAiProviderBackend::with_loopback_origin(&srv.origin).unwrap();
    let engine = SiopeEngine::open_with_backend(Some(dir.path()), Arc::new(backend))
        .await
        .unwrap();

    let acc = engine
        .accounts
        .import_cookies(
            "chatgpt",
            Some("bridge"),
            vec![chatgpt_cookie()],
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();

    // Verify project attachment 404 fallback through real webai.rs + webai-provider.
    let synced_projects = engine.projects.sync_account(&acc.key).await.unwrap();
    let proj_fb = synced_projects
        .iter()
        .find(|p| p.remote_id.as_deref() == Some("proj_fb"))
        .expect("proj_fb discovered from loopback sidebar");
    let atts = engine.projects.list_attachments(&proj_fb.id).await.unwrap();
    assert!(
        atts.iter().any(|a| a.id == "file_fb_1"),
        "expected fallback attachment file_fb_1, got {atts:?}"
    );

    // Verify ChatGPT mapping filter + stale row pruning through real webai.rs -> webai-provider.
    let chat = engine
        .chats
        .create(&acc.key, Some("Bridge Chat"), None, false)
        .await
        .unwrap();
    engine
        .chats
        .bind_remote_id(&chat.id, "conv-bridge")
        .await
        .unwrap();
    assert!(engine.chats.sync_chat(&chat.id).await.unwrap());
    let msgs = engine.chats.get_all_messages(&chat.id).await.unwrap();
    let texts: Vec<&str> = msgs.iter().map(|m| m.text.as_str()).collect();
    assert_eq!(
        texts,
        vec!["hello", "visible reply"],
        "unexpected filtered msgs: {texts:?}"
    );

    // Second sync drops n-final from mapping -> stale local row must be pruned.
    srv.set(
        "/backend-api/conversation/conv-bridge",
        MockReply::json(
            200,
            "OK",
            serde_json::json!({
                "id": "conv-bridge",
                "title": "Bridge Chat",
                "current_node": "n-user",
                "mapping": {
                    "n-user": {
                        "id": "n-user",
                        "parent": null,
                        "message": {
                            "id": "m-user",
                            "author": { "role": "user" },
                            "content": { "content_type": "text", "parts": ["hello"] },
                            "recipient": "all",
                            "create_time": 100.0
                        }
                    }
                }
            }),
        ),
    );
    assert!(engine.chats.sync_chat(&chat.id).await.unwrap());
    let pruned = engine.chats.get_all_messages(&chat.id).await.unwrap();
    assert_eq!(pruned.len(), 1);
    assert_eq!(pruned[0].text, "hello");

    // Verify HTTP error taxonomy mapping (404, 401, then 429 + Retry-After).
    // Test 429 last because webai-provider enforces a real transport cooldown after 429.
    for (remote_id, status, reason, extra, expected_code, expect_retry, expected_submitted) in [
        (
            "conv-404",
            404,
            "Not Found",
            vec![("Content-Type", "application/json".into())],
            ErrorCode::NotFound,
            false,
            Some(false),
        ),
        (
            "conv-401",
            401,
            "Unauthorized",
            vec![("Content-Type", "application/json".into())],
            ErrorCode::AuthError,
            false,
            Some(false),
        ),
        (
            "conv-403",
            403,
            "Forbidden",
            vec![("Content-Type", "application/json".into())],
            ErrorCode::BackendError,
            false,
            Some(false),
        ),
        (
            "conv-422",
            422,
            "Unprocessable Entity",
            vec![("Content-Type", "application/json".into())],
            ErrorCode::BackendError,
            false,
            Some(false),
        ),
        (
            "conv-500",
            500,
            "Internal Server Error",
            vec![("Content-Type", "application/json".into())],
            ErrorCode::BackendError,
            false,
            None,
        ),
        (
            "conv-429",
            429,
            "Too Many Requests",
            vec![
                ("Content-Type", "application/json".into()),
                ("Retry-After", "3".into()),
            ],
            ErrorCode::RateLimited,
            true,
            Some(false),
        ),
    ] {
        srv.set(
            &format!("/backend-api/conversation/{remote_id}"),
            MockReply {
                status,
                reason,
                extra_headers: extra,
                body: serde_json::json!({"detail": reason}).to_string(),
            },
        );
        let c = engine
            .chats
            .create(&acc.key, Some(remote_id), None, false)
            .await
            .unwrap();
        engine.chats.bind_remote_id(&c.id, remote_id).await.unwrap();
        let err = engine
            .chats
            .sync_chat(&c.id)
            .await
            .expect_err("expected mapped RPC error");
        assert_eq!(
            err.code, expected_code,
            "wrong mapping for HTTP {status}: {err:?}"
        );
        assert_eq!(
            err.message_submitted, expected_submitted,
            "wrong message_submitted for HTTP {status}: {err:?}"
        );
        if expect_retry {
            assert!(
                err.retry_after.is_some_and(|s| s >= 1.0),
                "expected retry_after on 429, got {err:?}"
            );
        }
    }

    engine.shutdown().await;
}
