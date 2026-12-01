"""Static typing contract checks verified by Pyright during CI."""

from __future__ import annotations

from siopechat_backend import (
    AccountInfo,
    AppSettings,
    ArtifactRecord,
    ChatPage,
    ChatSummary,
    ChatWindow,
    DownloadRecord,
    FilePreview,
    MessageRecord,
    ModelInfo,
    ProjectRecord,
    SiopeBackend,
    StreamUpdate,
    UpdateInfo,
    WebAIProviderType,
    WebSearchTool,
)


async def verify_contracts() -> None:
    async with SiopeBackend.open() as backend:
        settings: AppSettings = await backend.settings.update(language="tr")
        accounts: tuple[AccountInfo, ...] = await backend.accounts.list()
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

        async for update in backend.messages.send(chat.id, "hi", tool=WebSearchTool()):
            upd: StreamUpdate = update
            if upd.message is not None:
                msg: MessageRecord = upd.message
                if msg.artifacts:
                    art: ArtifactRecord = msg.artifacts[0]
                    dl: DownloadRecord = await backend.downloads.download_artifact(chat.id, art)
                    preview: FilePreview = await backend.downloads.read_preview(dl.path)
                    _ = preview.language

        upd_info: UpdateInfo = await backend.updater.check_update(current_version="0.1.0")
        _ = (settings, accounts, models, page, window, proj, upd_info)
