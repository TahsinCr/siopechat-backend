"""Unit tests for DownloadsService: remote/inline download, preview, security, export."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path

from siopechat_backend import SiopeBackend, StorageError, WebAIProviderType
from tests.fakes import FakeProviderRegistry


class DownloadsAndPreviewTests(unittest.IsolatedAsyncioTestCase):
    async def test_download_preview_truncation_binary_security_and_export(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                chat = await backend.chats.create(acc.key, title="Artifacts Demo")
                completed_msg = None
                async for upd in backend.messages.send(chat.id, "generate artifact"):
                    if upd.kind == "completed":
                        completed_msg = upd.message
                assert completed_msg is not None

                inline_art, remote_art = completed_msg.artifacts
                inline_preview = await backend.downloads.read_preview(inline_art)
                self.assertEqual(inline_preview.language, "python")
                self.assertIn("print('hello')", inline_preview.text)
                self.assertFalse(inline_preview.is_binary)

                dl_record = await backend.downloads.download_artifact(chat.id, remote_art)
                self.assertEqual(dl_record.state, "completed")
                remote_preview = await backend.downloads.read_preview(dl_record.path)
                self.assertEqual(remote_preview.language, "markdown")
                self.assertIn("Remote Report", remote_preview.text)

                big_file = backend.paths.downloads_dir / "big.json"
                big_file.write_text('{"k": "' + ("x" * 100) + '"}', encoding="utf-8")
                truncated_preview = await backend.downloads.read_preview(big_file, max_bytes=32)
                self.assertTrue(truncated_preview.truncated)
                self.assertEqual(truncated_preview.language, "json")

                unicode_file = backend.paths.downloads_dir / "unicode.txt"
                unicode_file.write_text("AğB", encoding="utf-8")
                preview = await backend.downloads.read_preview(unicode_file, max_bytes=2)
                self.assertTrue(preview.truncated)
                self.assertFalse(preview.is_binary)
                self.assertEqual(preview.text, "A")

                bin_file = backend.paths.downloads_dir / "img.bin"
                bin_file.write_bytes(b"\x89PNG\r\n\x1a\n\x00\x00")
                bin_preview = await backend.downloads.read_preview(bin_file)
                self.assertTrue(bin_preview.is_binary)
                self.assertEqual(bin_preview.text, "")

                outside = Path(tmp) / "outside.txt"
                outside.write_text("do not read", encoding="utf-8")
                with self.assertRaises(StorageError):
                    await backend.downloads.read_preview(outside)

                md_path, second = await asyncio.gather(
                    backend.downloads.export_chat(chat.id, "markdown"),
                    backend.downloads.export_chat(chat.id, "markdown"),
                )
                self.assertNotEqual(md_path, second)
                self.assertEqual(md_path.read_bytes(), second.read_bytes())
                json_path = await backend.downloads.export_chat(chat.id, "json")
                self.assertIn("# Artifacts Demo", md_path.read_text(encoding="utf-8"))
                self.assertIn("Echo(generate artifact)", json_path.read_text(encoding="utf-8"))

                downloads = await backend.downloads.list_downloads()
                self.assertEqual(downloads, (dl_record,))
                self.assertEqual(
                    await backend.downloads.list_downloads(account_key=acc.key, chat_id=chat.id),
                    downloads,
                )
                self.assertEqual(await backend.downloads.list_downloads(chat_id="missing"), ())
                self.assertEqual(await backend.downloads.list_downloads(account_key="missing"), ())
                await backend.downloads.remove_download(dl_record.id, delete_file=True)
                self.assertFalse(Path(dl_record.path).exists())


if __name__ == "__main__":
    unittest.main()
