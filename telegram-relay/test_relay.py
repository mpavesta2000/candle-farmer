import json
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch

from relay import (
    DOCUMENT_PATH, Events, FEED_PATH, MAX_FILE_BYTES, MEDIA_PATH, Settings, Telegram,
    TelegramError, WEBHOOK_PATH, handler_for,
)


CHAT_ID = -1001250194014
WEBHOOK_SECRET = "telegram-webhook-test"
ERP_TOKEN = "erp-reader-test"
JPEG = b"\xff\xd8\xffmock"
PDF = b"%PDF-1.7\nmock"
PNG = b"\x89PNG\r\n\x1a\nmock"
PDF_DOCUMENT = {"file_id": "pdf", "file_name": "قیمت‌ها.pdf", "mime_type": "application/pdf", "file_size": len(PDF)}
PNG_DOCUMENT = {"file_id": "png", "file_name": "stock.PNG", "mime_type": "application/octet-stream"}


def update(update_id=30, chat_id=CHAT_ID, kind="message", **fields):
    message = {
        "chat": {"id": chat_id, "type": "supergroup"},
        "message_id": 21,
        "date": 1796500000,
        "caption": "موجودی جدید",
        "media_group_id": "album",
        "photo": [
            {"file_id": "full", "width": 1200, "height": 800},
            {"file_id": "small", "width": 160, "height": 120},
        ],
    }
    message.update(fields)
    return {"update_id": update_id, kind: message}


class TelegramStub:
    def __init__(self):
        self.downloads = []

    def download(self, file_id, content_type):
        self.downloads.append(file_id)
        return {"application/pdf": PDF, "image/png": PNG, "image/jpeg": JPEG}[content_type]


class RelayTest(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.db = Path(self.scratch.name) / "queue.sqlite3"
        self.telegram = TelegramStub()
        settings = Settings(CHAT_ID, WEBHOOK_SECRET, ERP_TOKEN, self.db, 0)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0),
                                         handler_for(settings, Events(self.db), self.telegram))
        self.worker = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01})
        self.worker.start()
        self.addCleanup(self.stop_server)

    def stop_server(self):
        self.server.shutdown()
        self.worker.join()
        self.server.server_close()

    def request(self, method, path, headers, body=None):
        conn = HTTPConnection("127.0.0.1", self.server.server_port, timeout=3)
        try:
            conn.request(method, path, body, headers)
            response = conn.getresponse()
            self.response_headers = response.headers
            return response.status, response.read()
        finally:
            conn.close()

    def send(self, body, secret=WEBHOOK_SECRET):
        return self.request("POST", WEBHOOK_PATH, {
            "X-Telegram-Bot-Api-Secret-Token": secret,
            "Content-Type": "application/json",
        }, json.dumps(body))

    def read(self, path=FEED_PATH, token=ERP_TOKEN):
        return self.request("GET", path, {"Authorization": "Bearer " + token})

    def test_requires_both_secrets_and_ignores_other_chats_and_protected_posts(self):
        self.assertEqual(self.send(update(), secret="incorrect")[0], 403)
        self.assertEqual(self.send(update(chat_id=-22))[0], 204)
        self.assertEqual(self.send(update(has_protected_content=True))[0], 204)
        self.assertEqual(self.read(token="incorrect")[0], 401)
        self.assertEqual(json.loads(self.read()[1])["events"], [])

    def test_retries_and_edits_use_a_stable_local_cursor(self):
        self.assertEqual(self.send(update())[0], 204)
        self.assertEqual(self.send(update())[0], 204)
        self.assertEqual(self.send(update(31, kind="edited_message", caption="قیمت جدید"))[0], 204)
        status, body = self.read(FEED_PATH + "?limit=1")
        self.assertEqual(status, 200)
        first = json.loads(body)
        self.assertTrue(first["hasMore"])
        self.assertEqual(first["events"][0]["text"], "موجودی جدید")
        self.assertEqual(first["events"][0]["sourceUrl"], "https://t.me/c/1250194014/21")
        self.assertEqual(first["events"][0]["albumId"], "album")
        tail = json.loads(self.read(FEED_PATH + f"?after={first['nextCursor']}")[1])
        self.assertFalse(tail["hasMore"])
        self.assertEqual([event["type"] for event in tail["events"]], ["edited_message"])
        self.assertEqual(tail["events"][0]["text"], "قیمت جدید")
        self.assertEqual(Events(self.db).page(CHAT_ID, 0, 10)["nextCursor"], tail["nextCursor"])

    def test_photo_download_uses_the_saved_message_and_only_runs_on_demand(self):
        self.send(update())
        event = json.loads(self.read()[1])["events"][0]
        self.assertNotIn("file_id", json.dumps(event))
        self.assertEqual(self.telegram.downloads, [])
        self.assertEqual(self.read(event["photo"]["preview"], token="incorrect")[0], 401)
        self.assertEqual(self.read(MEDIA_PATH + "/999/original")[0], 404)
        self.assertEqual(self.read(event["photo"]["preview"]), (200, JPEG))
        self.assertEqual(self.read(event["photo"]["original"]), (200, JPEG))
        self.assertEqual(self.telegram.downloads, ["small", "full"])

    def test_photo_pdf_and_image_as_file_can_share_an_album_without_captions(self):
        self.assertEqual(self.send(update(caption=""))[0], 204)
        self.assertEqual(self.send(update(31, photo=[], caption="", message_id=22, document=PDF_DOCUMENT))[0], 204)
        self.assertEqual(self.send(update(32, photo=[], caption="", message_id=23, document=PNG_DOCUMENT))[0], 204)
        found = json.loads(self.read()[1])["events"]
        self.assertEqual([event["albumId"] for event in found], ["album"] * 3)
        photo, pdf, image = found
        self.assertIn("photo", photo)
        self.assertEqual(pdf["document"]["fileName"], "قیمت‌ها.pdf")
        self.assertEqual(image["document"]["contentType"], "image/png")
        self.assertEqual(self.read(pdf["document"]["download"], token="incorrect")[0], 401)
        self.assertEqual(self.read(pdf["document"]["download"]), (200, PDF))
        self.assertEqual(self.response_headers.get("Content-Type"), "application/pdf")
        self.assertEqual(self.response_headers.get("Content-Disposition"), "attachment")
        self.assertEqual(self.read(image["document"]["download"]), (200, PNG))
        self.assertEqual(self.response_headers.get("Content-Type"), "image/png")

    def test_oversize_pdf_is_listed_without_calling_telegram_for_the_file(self):
        document = {**PDF_DOCUMENT, "file_size": MAX_FILE_BYTES + 1}
        self.assertEqual(self.send(update(photo=[], caption="", document=document))[0], 204)
        event = json.loads(self.read()[1])["events"][0]
        self.assertFalse(event["document"]["downloadable"])
        self.assertNotIn("download", event["document"])
        self.assertEqual(self.read(DOCUMENT_PATH + f"/{event['cursor']}")[0], 413)
        self.assertEqual(self.telegram.downloads, [])

    def test_existing_photo_database_is_upgraded_in_place(self):
        previous = self.db.with_name("previous.sqlite3")
        db = sqlite3.connect(previous)
        try:
            db.execute("""
                CREATE TABLE events (cursor INTEGER PRIMARY KEY AUTOINCREMENT, update_id INTEGER UNIQUE,
                    chat_id INTEGER NOT NULL, payload TEXT NOT NULL, preview_id TEXT, original_id TEXT)
            """)
            db.execute("INSERT INTO events VALUES (1, 30, ?, '{}', 'small', 'full')", (CHAT_ID,))
            db.commit()
        finally:
            db.close()

        events = Events(previous)
        page = events.page(CHAT_ID, 0, 10)
        self.assertEqual(page["nextCursor"], 1)
        self.assertEqual(page["events"][0]["photo"]["preview"], MEDIA_PATH + "/1/preview")
        self.assertEqual(events.photo_id(CHAT_ID, 1, "preview"), "small")
        events.append(31, {"chatId": CHAT_ID, "document": {"downloadable": True}}, None, None, "pdf")
        self.assertEqual(events.document(CHAT_ID, 2)[0], "pdf")

    def test_telegram_download_checks_the_expected_file_type(self):
        telegram = Telegram("fake-bot-token")
        with (patch.object(telegram, "api", return_value={"file_path": "documents/file_1.pdf"}),
              patch.object(telegram, "request", side_effect=[PDF, b"<html>wrong content</html>"])):
            self.assertEqual(telegram.download("pdf", "application/pdf"), PDF)
            with self.assertRaisesRegex(TelegramError, "expected file format"):
                telegram.download("pdf", "application/pdf")

    def test_rejects_bad_cursor_and_persisted_other_chat_is_never_visible(self):
        self.assertEqual(self.read(FEED_PATH + "?after=-1")[0], 400)
        Events(self.db).append(50, {"chatId": -22, "messageId": 4, "text": "other group"}, "other", "other")
        self.assertEqual(json.loads(self.read()[1])["events"], [])
        self.assertEqual(self.read(MEDIA_PATH + "/1/original")[0], 404)


if __name__ == "__main__":
    unittest.main()
