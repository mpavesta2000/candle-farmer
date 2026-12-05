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
    DOCUMENT_PATH, Events, FEED_PATH, IMPORT_PATH, MAX_FILE_BYTES, MEDIA_PATH, Settings, Telegram,
    TelegramError, WEBHOOK_PATH, handler_for,
)


from report_analysis import AnalysisConfig, OpenAIReporter, ReportWorker, report_content

CHAT_ID = -1001250194014
ANALYSIS = AnalysisConfig("synthetic-key", "chosen-test-model", (109,), 1796499999)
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
                                         handler_for(settings, Events(self.db), self.telegram, ANALYSIS))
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

    def test_inbox_pages_newest_messages_and_filters_media_after_edits(self):
        self.send(update())
        self.send(update(31, kind="edited_message", caption="new caption"))
        self.send(update(32, message_id=22, photo=[], document=PDF_DOCUMENT))
        self.send(update(33, message_id=23, photo=[], document=PNG_DOCUMENT))

        path = FEED_PATH + "?order=newest&limit=1"
        first = json.loads(self.read(path)[1])
        self.assertEqual([entry["messageId"] for entry in first["events"]], [23])
        self.assertTrue(first["hasMore"])
        second = json.loads(self.read(path + f"&before={first['nextBefore']}")[1])
        self.assertEqual([entry["messageId"] for entry in second["events"]], [22])
        images = json.loads(self.read(FEED_PATH + "?order=newest&media=images")[1])["events"]
        self.assertEqual([entry["messageId"] for entry in images], [23, 21])
        self.assertEqual(images[-1]["text"], "new caption")
        pdfs = json.loads(self.read(FEED_PATH + "?order=newest&media=pdf")[1])["events"]
        self.assertEqual([entry["messageId"] for entry in pdfs], [22])

    def test_recovered_pdf_requires_a_local_import_secret_and_is_idempotent(self):
        headers = {"X-Telegram-Message-Id": "4", "X-Telegram-Bot-Api-Secret-Token": WEBHOOK_SECRET}
        self.assertEqual(self.request("POST", IMPORT_PATH, {"Authorization": "Bearer " + ERP_TOKEN}, PDF)[0], 403)
        self.assertEqual(self.request("POST", IMPORT_PATH, headers, b"not a PDF")[0], 400)
        first = self.request("POST", IMPORT_PATH, headers, PDF)
        self.assertEqual(first[0], 200)
        self.assertEqual(self.request("POST", IMPORT_PATH, headers, PDF), first)

        entries = json.loads(self.read(FEED_PATH + "?order=newest&media=pdf")[1])["events"]
        self.assertEqual([entry["messageId"] for entry in entries], [4])
        self.assertEqual(entries[0]["type"], "recovered_message")
        self.assertEqual(entries[0]["sourceUrl"], "https://t.me/c/1250194014/4")
        path = entries[0]["document"]["download"]
        self.assertEqual(self.read(path, token="wrong")[0], 401)
        self.assertEqual(self.read(path), (200, PDF))
        self.assertEqual(self.response_headers["Content-Type"], "application/pdf")
        self.assertEqual(self.telegram.downloads, [])

    def test_feed_carries_the_verified_opt_in_and_a_protected_edit_withdraws_it(self):
        author = {"id": 109}
        self.send(update(80, caption="New stock\n#erp_ai", **{"from": author}))
        raw = json.loads(self.read()[1])["events"][0]
        self.assertEqual(raw["submittedBy"], 109)
        self.send(update(81, kind="edited_message", has_protected_content=True, edit_date=1796500010))
        latest = json.loads(self.read(FEED_PATH + "?order=newest")[1])["events"]
        self.assertEqual(latest, [])
        changes = json.loads(self.read(FEED_PATH + "?after=1")[1])["events"]
        self.assertEqual(changes[0]["type"], "withdrawn")
        self.assertNotIn("submittedBy", changes[0])

    def test_report_queue_requires_author_specific_opt_in_and_never_extracts_old_posts(self):
        marked = {"caption": "Stock figures\n#erp_ai", "from": {"id": 109}}
        self.send(update(100, **marked))
        self.send(update(101, message_id=22, **{**marked, "from": {"id": 444}}))
        self.send(update(102, message_id=23, **{**marked, "caption": "Stock figures #erp_ai"}))
        self.send(update(103, message_id=24, **{**marked, "caption": "#erp_ait"}))
        self.send(update(104, message_id=25, **{**marked, "date": 1796499900}))
        self.send(update(105, message_id=26, **{**marked, "forward_origin": {"type": "user"}}))
        self.send(update(106, message_id=27, **{**marked, "sender_chat": {"id": CHAT_ID}}))
        self.send(update(107, message_id=28, **{**marked, "has_protected_content": True}))

        report = {
            "title": "Vehicle stock", "category": "inventory", "summary": "Three cars listed",
            "readable": True, "complete": False,
            "vehicles": [], "facts": [], "actions": [], "review": ["Check the bottom row"],
        }
        reporter = OpenAIReporter(ANALYSIS)
        events = Events(self.db)
        worker = ReportWorker(events, CHAT_ID, self.telegram, TelegramError, ANALYSIS, reporter)
        with patch.object(reporter, "analyze", return_value=report) as analyze:
            self.assertTrue(worker.process_one())
            self.assertFalse(worker.process_one())
            content = analyze.call_args.args[0]
            self.assertEqual(content[0]["text"], "Stock figures")
            self.assertEqual(content[1]["type"], "input_image")
            self.assertTrue(content[1]["image_url"].startswith("data:image/jpeg;base64,"))

        path = FEED_PATH + "?order=newest&media="
        entries = json.loads(self.read(path + "board")[1])["events"]
        self.assertEqual([entry["messageId"] for entry in entries], [21])
        self.assertEqual(entries[0]["analysis"]["report"], report)
        self.assertEqual(len(json.loads(self.read(path + "review")[1])["events"]), 1)
        self.assertEqual(self.read(path + "reports", token="wrong")[0], 401)

        self.send(update(108, kind="edited_message", caption="Removed tag", **{"from": {"id": 109}}))
        self.assertEqual(json.loads(self.read(path + "reports")[1])["events"], [])
        self.assertEqual(json.loads(self.read(path + "board")[1])["events"], [])
        self.assertFalse(worker.process_one())

    def test_openai_request_contains_pdf_and_asks_for_structured_result(self):
        report = {
            "title": "List", "category": "pricing", "summary": "Price is listed",
            "readable": True, "complete": True, "vehicles": [{
                "vehicle": "Corolla", "quantity": "", "price": "100", "unit": "تومان",
                "status": "", "evidence": "Page 2",
            }], "facts": [], "actions": [], "review": [],
        }
        entry = {"text": "#erp_ai", "document": {"contentType": "application/pdf", "downloadable": True}}
        content = report_content(entry, None, "pdf", self.telegram.download)
        self.assertEqual(content[0]["type"], "input_file")
        self.assertTrue(content[0]["file_data"].startswith("data:application/pdf;base64,"))
        provider = {
            "status": "completed",
            "output": [{"type": "message", "content": [{"type": "output_text", "text": json.dumps(report)}]}],
        }
        with patch("report_analysis.HTTPSConnection") as http:
            connection = http.return_value
            response = connection.getresponse.return_value
            response.status = 200
            response.read.return_value = json.dumps(provider).encode()
            self.assertEqual(OpenAIReporter(ANALYSIS).analyze(content), report)
            request = json.loads(connection.request.call_args.args[2])
            self.assertEqual(request["model"], "chosen-test-model")
            self.assertFalse(request["store"])
            self.assertTrue(request["text"]["format"]["strict"])
            http.assert_called_once_with("api.openai.com", timeout=60)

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
