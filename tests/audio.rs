//! Audio capability checks, inspect, validate, transcribe, and live PCM16 streaming.

use std::sync::Arc;

use bytes::Bytes;
use siopechat_backend::SiopeEngine;
use siopechat_protocol::ErrorCode;
use siopechat_tests_common::{
    make_wav_bytes, open_fake_engine, sample_cookie, FakeProviderBackend, FakeProviderState,
};

#[tokio::test]
async fn audio_capabilities_inspect_validate_transcribe_and_stream() {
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

    assert!(engine.audio.supports_transcription(&acc.key).await.unwrap());
    let limits = engine.audio.get_limits(&acc.key).await.unwrap();
    assert!(limits.supports_live_stream);

    let wav_path = dir.path().join("clip.wav");
    std::fs::write(&wav_path, make_wav_bytes(16000, 1, 1600)).unwrap();

    let info = engine
        .audio
        .inspect(Some(wav_path.to_str().unwrap()), None, None, None, 16000, 1)
        .await
        .unwrap();
    assert_eq!(info.format, "wav");
    assert!(info.duration_seconds.unwrap_or(0.0) > 0.0);

    let valid = engine
        .audio
        .validate(
            &acc.key,
            Some(wav_path.to_str().unwrap()),
            None,
            None,
            None,
            0,
            0,
        )
        .await
        .unwrap();
    assert_eq!(valid.format, "wav");

    let tr = engine
        .audio
        .transcribe_file(&acc.key, wav_path.to_str().unwrap(), Some("tr"))
        .await
        .unwrap();
    assert!(tr.text.contains("clip.wav"));
    assert_eq!(tr.language.as_deref(), Some("tr"));

    let (sid, mut rx) = engine
        .audio
        .start_session(&acc.key, 16000, 1, None)
        .await
        .unwrap();
    engine
        .audio
        .push_pcm(sid, Bytes::from(vec![0u8; 320]))
        .await
        .unwrap();
    engine.audio.finish_session(sid).await.unwrap();
    let final_ev = rx.recv().await.unwrap();
    assert!(final_ev.is_final);
    assert_eq!(final_ev.text, "dictated:320");

    // Unsupported empty file fails with AudioError.
    let empty = dir.path().join("empty.wav");
    std::fs::write(&empty, []).unwrap();
    let empty_err = engine
        .audio
        .inspect(Some(empty.to_str().unwrap()), None, None, None, 16000, 1)
        .await
        .unwrap_err();
    assert_eq!(empty_err.code, ErrorCode::AudioError);

    engine.shutdown().await;
}

#[tokio::test]
async fn audio_rejects_account_without_transcribe_capability() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(FakeProviderBackend {
        state: Arc::new(FakeProviderState {
            capabilities: Some(vec!["chat".into()]),
            ..Default::default()
        }),
    });
    let engine = SiopeEngine::open_with_backend(Some(dir.path()), backend)
        .await
        .unwrap();
    let acc = engine
        .accounts
        .import_cookies(
            "claude",
            Some("noaudio"),
            vec![sample_cookie("tok")],
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    assert!(!engine.audio.supports_transcription(&acc.key).await.unwrap());
    let wav = dir.path().join("clip.wav");
    std::fs::write(&wav, make_wav_bytes(16000, 1, 800)).unwrap();
    let err = engine
        .audio
        .validate(
            &acc.key,
            Some(wav.to_str().unwrap()),
            None,
            None,
            None,
            0,
            0,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::UnsupportedFeature);
    engine.shutdown().await;
}
