"""Static typing contract checks verified by Pyright during CI."""

from __future__ import annotations

from siopechat_backend import (
    AccountInfo,
    AppSettings,
    ArtifactRecord,
    AudioFormat,
    AudioInfo,
    AudioLimits,
    BrowserProfileInfo,
    ChatPage,
    ChatSummary,
    ChatWindow,
    DownloadRecord,
    FilePreview,
    ManagedAudioSession,
    MessageMetrics,
    MessageRecord,
    ModelInfo,
    ProjectRecord,
    SearchResult,
    SiopeBackend,
    StreamUpdate,
    TagRecord,
    TranscriptionEvent,
    TranscriptionResult,
    UpdateInfo,
    UserAttachmentRecord,
    WebAIProviderType,
    WebSearchTool,
)


async def verify_contracts() -> None:
    async with SiopeBackend.open() as backend:
        settings: AppSettings = await backend.settings.update(language="tr")
        accounts: tuple[AccountInfo, ...] = await backend.accounts.list()
        profiles: tuple[BrowserProfileInfo, ...] = backend.accounts.list_browser_profiles()
        acc: AccountInfo = await backend.accounts.add_from_cookies(
            WebAIProviderType.CHATGPT,
            {"__Secure-next-auth.session-token": "dummy"},
            label="personal",
        )
        models: tuple[ModelInfo, ...] = await backend.models.list(acc.key)
        page: ChatPage = await backend.chats.list(acc.key, limit=20)
        chat: ChatSummary = await backend.chats.create(acc.key, title="Demo")
        window: ChatWindow = await backend.chats.open(chat.id, limit=40)
        proj: ProjectRecord = await backend.projects.create(acc.key, "Proj")
        tag: TagRecord = await backend.tags.set("summarize", "Summarize concisely")
        hits: tuple[SearchResult, ...] = await backend.search.query("Demo")

        async for update in backend.messages.send(chat.id, "hi", tool=WebSearchTool()):
            upd: StreamUpdate = update
            if upd.message is not None:
                msg: MessageRecord = upd.message
                metrics: MessageMetrics | None = msg.metrics
                u_atts: tuple[UserAttachmentRecord, ...] = msg.attachments
                if msg.artifacts:
                    art: ArtifactRecord = msg.artifacts[0]
                    dl: DownloadRecord = await backend.downloads.download_artifact(chat.id, art)
                    preview: FilePreview = await backend.downloads.read_preview(dl.path)
                    _ = (preview.language, metrics, u_atts)

        upd_info: UpdateInfo = await backend.updater.check_update(current_version="0.1.0")

        can_transcribe: bool = await backend.audio.supports_transcription(acc.key)
        limits: AudioLimits = await backend.audio.get_limits(acc.key)
        audio_info: AudioInfo = await backend.audio.validate(
            acc.key, b"\x00\x01" * 400, format=AudioFormat.PCM16
        )
        tr_result: TranscriptionResult = await backend.audio.transcribe(
            acc.key, b"\x00\x01" * 400, chat_id=chat.id
        )
        async for tr_ev in backend.audio.transcribe_stream(acc.key, [b"\x00\x01"]):
            ev_typed: TranscriptionEvent = tr_ev
            _ = ev_typed.text
        session_cm: ManagedAudioSession = backend.audio.session(acc.key, chat_id=chat.id)
        async with session_cm as sess:
            await sess.send(b"\x00\x01")
            sess_res: TranscriptionResult = await sess.finish()
            _ = sess_res.text

        _ = (
            settings,
            accounts,
            profiles,
            models,
            page,
            window,
            proj,
            tag,
            hits,
            upd_info,
            can_transcribe,
            limits,
            audio_info,
            tr_result,
        )
