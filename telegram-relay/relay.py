"""Receive Telegram webhooks on the VPS and expose an authenticated ERP feed."""

import argparse
from contextlib import closing
from dataclasses import dataclass
from hmac import compare_digest
from http.client import HTTPException, HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
from threading import Event, Thread
from urllib.parse import parse_qs, quote, urlencode, urlsplit

from report_analysis import AnalysisConfig, OpenAIReporter, ReportWorker, submitted_author

MAX_WEBHOOK_BYTES = 1024 * 1024
MAX_FILE_BYTES = 20 * 1024 * 1024
SECRET_PATTERN = r"[A-Za-z0-9_-]{32,256}"
WEBHOOK_PATH = "/telegram-relay/webhook"
FEED_PATH = "/telegram-relay/v1/events"
MEDIA_PATH = "/telegram-relay/v1/photos"
DOCUMENT_PATH = "/telegram-relay/v1/documents"
IMPORT_PATH = "/internal/telegram-relay/import-pdf"
DOCUMENT_TYPES = {
    ".pdf": "application/pdf",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".png": "image/png",
    ".webp": "image/webp",
    ".gif": "image/gif",
    ".heic": "image/heic",
    ".heif": "image/heif",
}
LOG = logging.getLogger(__name__)


def required(name, pattern):
    value = os.environ.get(name, "")
    if not re.fullmatch(pattern, value):
        raise ValueError(f"Set {name} to a valid value in the relay environment")
    return value


def bot_token():
    return required("TELEGRAM_BOT_TOKEN", r"[0-9]+:[A-Za-z0-9_-]+")


@dataclass(frozen=True)
class Settings:
    chat_id: int
    webhook_secret: str
    feed_token: str
    database_path: Path
    port: int

    @classmethod
    def from_env(cls):
        webhook_secret = required("TELEGRAM_WEBHOOK_SECRET", SECRET_PATTERN)
        feed_token = required("TELEGRAM_FEED_TOKEN", SECRET_PATTERN)
        if webhook_secret == feed_token:
            raise ValueError("Use different secrets for the webhook and for the ERP feed")
        return cls(
            int(required("TELEGRAM_CHAT_ID", r"-[1-9][0-9]{0,15}")),
            webhook_secret,
            feed_token,
            Path(os.environ.get("TELEGRAM_RELAY_DB", "./relay-data/events.sqlite3")),
            int(os.environ.get("TELEGRAM_RELAY_PORT", "8788")),
        )


class TelegramError(Exception):
    """An upstream request could not be completed."""


class FileTooLarge(TelegramError):
    """The Bot API cannot download this file."""


class Telegram:
    def __init__(self, token):
        self.token = token

    def request(self, path, max_bytes, fields=None):
        try:
            with closing(HTTPSConnection("api.telegram.org", timeout=20)) as connection:
                if fields is None:
                    connection.request("GET", path)
                else:
                    connection.request("POST", path, urlencode(fields),
                                       {"Content-Type": "application/x-www-form-urlencoded"})
                response = connection.getresponse()
                if response.status != 200:
                    raise TelegramError(f"Telegram returned HTTP {response.status}")
                data = response.read(max_bytes + 1)
        except (OSError, HTTPException):
            raise TelegramError("Could not contact Telegram") from None
        if len(data) > max_bytes:
            raise TelegramError("Telegram response exceeded the configured size")
        return data

    def api(self, method, **fields):
        data = self.request(f"/bot{self.token}/{method}", MAX_WEBHOOK_BYTES, fields)
        try:
            result = json.loads(data)
            if result["ok"]:
                return result["result"]
        except (ValueError, KeyError, TypeError):
            pass
        raise TelegramError("Telegram did not return a valid result")

    def download(self, file_id, content_type):
        result = self.api("getFile", file_id=file_id)
        file_path = result.get("file_path", "")
        if result.get("file_size", 0) > MAX_FILE_BYTES:
            raise FileTooLarge("File exceeds the Bot API download limit")
        if not file_path:
            raise TelegramError("Telegram did not provide a file path")
        data = self.request(f"/file/bot{self.token}/{quote(file_path, safe='/')}", MAX_FILE_BYTES)
        if not matches_file_type(data, content_type):
            raise TelegramError("Telegram did not return the expected file format")
        return data


def matches_file_type(data, content_type):
    if content_type == "image/webp":
        return data.startswith(b"RIFF") and data[8:12] == b"WEBP"
    if content_type in {"image/heic", "image/heif"}:
        return data[4:8] == b"ftyp" and data[8:12] in {
            b"heic", b"heix", b"hevc", b"hevx", b"mif1", b"msf1",
        }
    headers = {
        "application/pdf": (b"%PDF-",),
        "image/jpeg": (b"\xff\xd8\xff",),
        "image/png": (b"\x89PNG\r\n\x1a\n",),
        "image/gif": (b"GIF87a", b"GIF89a"),
    }
    return data.startswith(headers.get(content_type, ()))


def document_metadata(document):
    if not isinstance(document, dict) or not isinstance(document.get("file_id"), str):
        return None
    name = document.get("file_name") or ""
    name = re.sub(r"[\x00-\x1f\x7f]", "", re.split(r"[/\\]", name)[-1])
    extension = Path(name).suffix.lower()
    content_type = document.get("mime_type")
    if not content_type or content_type == "application/octet-stream":
        content_type = DOCUMENT_TYPES.get(extension)
    if content_type not in DOCUMENT_TYPES.values():
        return None
    size = document.get("file_size")
    return {
        "fileName": name or ("document.pdf" if content_type == "application/pdf" else "image"),
        "contentType": content_type,
        "size": size,
        "downloadable": size is None or size <= MAX_FILE_BYTES,
    }


def message_event(update, allowed_chat):
    if not isinstance(update, dict) or type(update.get("update_id")) is not int:
        raise ValueError("update_id is required")
    kind = "edited_message" if "edited_message" in update else "message"
    message = update.get(kind)
    if not isinstance(message, dict):
        return None
    chat = message.get("chat")
    if (not isinstance(chat, dict) or chat.get("id") != allowed_chat
            or message.get("has_protected_content") or chat.get("has_protected_content")):
        return None

    event = {
        "type": kind,
        "chatId": chat["id"],
        "messageId": message.get("message_id"),
        "timestamp": message.get("date"),
        "editTimestamp": message.get("edit_date"),
        "albumId": message.get("media_group_id"),
        "topicId": message.get("message_thread_id"),
        "text": message.get("text") or message.get("caption") or "",
    }
    if type(event["messageId"]) is not int or event["messageId"] <= 0:
        return None
    photos = [photo for photo in message.get("photo", [])
              if isinstance(photo, dict) and isinstance(photo.get("file_id"), str)]
    document = message.get("document")
    details = document_metadata(document)
    if not isinstance(event["text"], str) or not (event["text"] or photos or details):
        return None
    if details:
        event["document"] = details
    username = chat.get("username")
    if isinstance(username, str) and re.fullmatch(r"[A-Za-z0-9_]+", username):
        event["sourceUrl"] = f"https://t.me/{username}/{event['messageId']}"
    elif chat["id"] < 0 and str(chat["id"]).startswith("-100") and chat.get("type") == "supergroup":
        event["sourceUrl"] = f"https://t.me/c/{str(chat['id'])[4:]}/{event['messageId']}"

    author = submitted_author(message, event["text"])
    if author is not None:
        event["submittedBy"] = author

    photos.sort(key=lambda photo: int(photo.get("width", 0)) * int(photo.get("height", 0)))
    return (
        event,
        photos[0]["file_id"] if photos else None,
        photos[-1]["file_id"] if photos else None,
        document["file_id"] if details else None,
    )


class Events:
    def __init__(self, path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self.connect()) as db, db:
            db.execute("PRAGMA journal_mode = WAL")
            db.execute("BEGIN IMMEDIATE")
            db.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    cursor INTEGER PRIMARY KEY AUTOINCREMENT,
                    update_id INTEGER NOT NULL UNIQUE,
                    chat_id INTEGER NOT NULL,
                    payload TEXT NOT NULL,
                    preview_id TEXT,
                    original_id TEXT,
                    document_id TEXT
                )
            """)
            columns = {row[1] for row in db.execute("PRAGMA table_info(events)")}
            if "document_id" not in columns:
                db.execute("ALTER TABLE events ADD COLUMN document_id TEXT")
            if "message_id" not in columns:
                db.execute("ALTER TABLE events ADD COLUMN message_id INTEGER")
                db.execute("UPDATE events SET message_id = json_extract(payload, '$.messageId')")
            db.execute("CREATE INDEX IF NOT EXISTS events_chat_cursor ON events(chat_id, cursor)")
            db.execute("CREATE INDEX IF NOT EXISTS events_chat_message ON events(chat_id, message_id, cursor)")
            db.execute("""
                CREATE TABLE IF NOT EXISTS recovered_pdfs (
                    cursor INTEGER PRIMARY KEY,
                    chat_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    contents BLOB NOT NULL,
                    UNIQUE(chat_id, message_id)
                )
            """)

            db.execute("""
                CREATE TABLE IF NOT EXISTS report_analyses (
                    cursor INTEGER PRIMARY KEY,
                    chat_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    author_id INTEGER NOT NULL,
                    posted_at INTEGER NOT NULL,
                    state TEXT NOT NULL DEFAULT 'pending',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    available_at INTEGER NOT NULL DEFAULT 0,
                    report TEXT,
                    UNIQUE(chat_id, message_id)
                )
            """)
            db.execute("CREATE INDEX IF NOT EXISTS pending_reports ON report_analyses(state, available_at)")

    def connect(self):
        return sqlite3.connect(self.path, timeout=10)

    def append(self, update_id, event, preview_id, original_id, document_id=None, *, analysis_author=None):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            chat, message = event["chatId"], event.get("messageId")
            insert = db.execute("""
                INSERT INTO events(update_id, chat_id, message_id, payload, preview_id, original_id, document_id)
                VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(update_id) DO NOTHING
            """, (update_id, chat, message, json.dumps(event, ensure_ascii=False),
                  preview_id, original_id, document_id))
            if not insert.rowcount:
                return
            newer = db.execute("""
                SELECT 1 FROM events
                WHERE chat_id = ? AND message_id = ? AND cursor <> ?
                    AND (COALESCE(json_extract(payload, '$.editTimestamp'), json_extract(payload, '$.timestamp'), 0), update_id)
                        > (?, ?)
                LIMIT 1
            """, (chat, message, insert.lastrowid, event.get("editTimestamp") or event.get("timestamp") or 0,
                  update_id)).fetchone()
            if newer:
                event.pop("submittedBy", None)
                event["type"] = "superseded"
                db.execute("UPDATE events SET payload = ? WHERE cursor = ?",
                           (json.dumps(event, ensure_ascii=False), insert.lastrowid))
                return
            db.execute("DELETE FROM report_analyses WHERE chat_id = ? AND message_id = ?", (chat, message))
            if analysis_author is not None:
                db.execute("""
                    INSERT INTO report_analyses(cursor, chat_id, message_id, author_id, posted_at)
                    VALUES (?, ?, ?, ?, ?)
                """, (insert.lastrowid, chat, message, analysis_author, event["timestamp"]))

    def revoke_analysis(self, chat_id, message_id):
        with closing(self.connect()) as db, db:
            db.execute("DELETE FROM report_analyses WHERE chat_id = ? AND message_id = ?", (chat_id, message_id))

    def clear_out_of_scope_analyses(self, chat_id, config):
        authors = config.author_ids or (-1,)
        placeholders = ",".join("?" for _ in authors)
        with closing(self.connect()) as db, db:
            db.execute(f"""
                DELETE FROM report_analyses WHERE chat_id = ?
                    AND (author_id NOT IN ({placeholders}) OR posted_at < ?)
            """, (chat_id, *authors, config.since))

    def import_pdf(self, chat_id, message_id, data):
        if not matches_file_type(data, "application/pdf"):
            raise ValueError("Imported file must be a PDF")
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("""
                SELECT cursor FROM recovered_pdfs WHERE chat_id = ? AND message_id = ?
            """, (chat_id, message_id)).fetchone()
            if existing:
                return existing[0]
            last = db.execute("""
                SELECT payload, preview_id, original_id FROM events
                WHERE chat_id = ? AND message_id = ? ORDER BY cursor DESC LIMIT 1
            """, (chat_id, message_id)).fetchone()
            event = json.loads(last[0]) if last else {
                "chatId": chat_id, "messageId": message_id, "text": "",
                "sourceUrl": f"https://t.me/c/{str(chat_id)[4:]}/{message_id}",
            }
            previous_document = event.get("document", {})
            event["type"] = "recovered_message"
            event["document"] = {
                "fileName": previous_document.get("fileName") or f"telegram-message-{message_id}.pdf",
                "contentType": "application/pdf", "size": len(data), "downloadable": True,
            }
            cursor = db.execute("""
                INSERT INTO events(update_id, chat_id, message_id, payload, preview_id, original_id)
                VALUES ((SELECT min(COALESCE(min(update_id), 0), 0) - 1 FROM events), ?, ?, ?, ?, ?)
            """, (chat_id, message_id, json.dumps(event, ensure_ascii=False),
                  last[1] if last else None, last[2] if last else None)).lastrowid
            db.execute("INSERT INTO recovered_pdfs VALUES (?, ?, ?, ?)", (cursor, chat_id, message_id, data))
            return cursor

    def page(self, chat_id, after, limit):
        with closing(self.connect()) as db:
            rows = db.execute("""
                SELECT cursor, payload, original_id IS NOT NULL
                FROM events WHERE chat_id = ? AND cursor > ? ORDER BY cursor LIMIT ?
            """, (chat_id, after, limit + 1)).fetchall()
        entries = self.format_entries(rows[:limit])
        return {"chatId": chat_id, "events": entries, "nextCursor": entries[-1]["cursor"] if entries else after,
                "hasMore": len(rows) > limit}

    def latest(self, chat_id, before, limit, media, config):
        authors = config.author_ids or (-1,)
        placeholders = ",".join("?" for _ in authors)
        with closing(self.connect()) as db:
            rows = db.execute(f"""
                SELECT e.cursor, e.payload, e.original_id IS NOT NULL, a.state, a.report
                FROM events e LEFT JOIN report_analyses a ON a.cursor = e.cursor
                    AND a.author_id IN ({placeholders}) AND a.posted_at >= ?
                WHERE e.chat_id = ? AND (? IS NULL OR e.cursor < ?)
                    AND COALESCE(json_extract(e.payload, '$.type'), '') NOT IN ('withdrawn','superseded')
                    AND NOT EXISTS (
                        SELECT 1 FROM events newer WHERE newer.chat_id = e.chat_id
                        AND newer.message_id = e.message_id AND newer.cursor > e.cursor
                        AND COALESCE(json_extract(newer.payload, '$.type'), '') <> 'superseded'
                    )
                    AND (
                        ? = 'all'
                        OR (? = 'images' AND (e.original_id IS NOT NULL
                            OR json_extract(e.payload, '$.document.contentType') LIKE 'image/%'))
                        OR (? = 'pdf' AND json_extract(e.payload, '$.document.contentType') = 'application/pdf')
                        OR (? = 'board' AND a.cursor IS NOT NULL)
                        OR (? = 'reports' AND a.state = 'done')
                        OR (? = 'review' AND (a.state IN ('failed','unsupported') OR (a.state = 'done'
                            AND (json_extract(a.report, '$.readable') = 0 OR json_extract(a.report, '$.complete') = 0
                                OR json_array_length(a.report, '$.review') > 0))))
                    )
                ORDER BY e.cursor DESC LIMIT ?
            """, (*authors, config.since, chat_id, before, before, media, media, media, media, media, media, limit + 1)).fetchall()
        entries = self.format_entries(rows[:limit])
        has_more = len(rows) > limit
        return {"events": entries, "nextBefore": entries[-1]["cursor"] if has_more else None,
                "hasMore": has_more, "analysisEnabled": config.enabled}

    @staticmethod
    def format_entries(rows):
        entries = []
        for cursor, payload, has_photo, *analysis in rows:
            message = json.loads(payload)
            message["cursor"] = cursor
            if has_photo:
                message["photo"] = {
                    "preview": f"{MEDIA_PATH}/{cursor}/preview",
                    "original": f"{MEDIA_PATH}/{cursor}/original",
                }
            if message.get("document", {}).get("downloadable"):
                message["document"]["download"] = f"{DOCUMENT_PATH}/{cursor}"
            if analysis and analysis[0]:
                state, report = analysis
                message["analysis"] = {"state": state, "report": json.loads(report) if report else None}
            entries.append(message)
        return entries

    def photo_id(self, chat_id, cursor, size):
        with closing(self.connect()) as db:
            row = db.execute("""
                SELECT preview_id, original_id FROM events WHERE chat_id = ? AND cursor = ?
            """, (chat_id, cursor)).fetchone()
        return row[0 if size == "preview" else 1] if row else None

    def document(self, chat_id, cursor):
        with closing(self.connect()) as db:
            row = db.execute("""
                SELECT e.document_id, e.payload, r.contents FROM events e
                LEFT JOIN recovered_pdfs r ON r.cursor = e.cursor
                WHERE e.chat_id = ? AND e.cursor = ? AND (e.document_id IS NOT NULL OR r.cursor IS NOT NULL)
            """, (chat_id, cursor)).fetchone()
        return (row[0], json.loads(row[1])["document"], row[2]) if row else None


def handler_for(settings, events, telegram, config=AnalysisConfig()):
    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            super().setup()
            self.connection.settimeout(25)

        def reply(self, status, body=b"", content_type="application/json; charset=utf-8", download=False):
            self.send_response(status)
            self.send_header("Cache-Control", "private, no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Type", content_type)
            if download:
                self.send_header("Content-Disposition", "attachment")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def reply_json(self, status, value):
            self.reply(status, json.dumps(value, ensure_ascii=False).encode("utf-8"))

        def authorized(self, name, expected):
            # Compare bytes so malformed non-ASCII headers fail cleanly.
            return compare_digest(self.headers.get(name, "").encode(), expected.encode())

        def do_POST(self):
            if self.path == IMPORT_PATH:
                self.import_pdf()
                return
            if self.path != WEBHOOK_PATH:
                self.reply(404)
                return
            if not self.authorized("X-Telegram-Bot-Api-Secret-Token", settings.webhook_secret):
                self.reply(403)
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= MAX_WEBHOOK_BYTES:
                    self.reply(413)
                    return
                update = json.loads(self.rfile.read(length))
                event = message_event(update, settings.chat_id)
                raw_message = update.get("edited_message") or update.get("message")
                if event:
                    events.append(update["update_id"], *event, analysis_author=config.author(raw_message, event[0]))
                elif isinstance(raw_message, dict):
                    chat = raw_message.get("chat")
                    message_id = raw_message.get("message_id")
                    if isinstance(chat, dict) and chat.get("id") == settings.chat_id and type(message_id) is int:
                        if "edited_message" in update and message_id > 0:
                            events.append(update["update_id"], {
                                "type": "withdrawn", "chatId": settings.chat_id, "messageId": message_id,
                                "timestamp": raw_message.get("date"), "editTimestamp": raw_message.get("edit_date"),
                                "text": "",
                            }, None, None)
                        else:
                            events.revoke_analysis(settings.chat_id, message_id)
            except (ValueError, TypeError):
                self.reply(400)
                return
            except sqlite3.Error:
                LOG.error("Could not commit a Telegram update to SQLite")
                self.reply(503)
                return
            self.reply(204)

        def import_pdf(self):
            if not self.authorized("X-Telegram-Bot-Api-Secret-Token", settings.webhook_secret):
                self.reply(403)
                return
            try:
                message_id = int(self.headers.get("X-Telegram-Message-Id", "0"))
                size = int(self.headers.get("Content-Length", "0"))
                if not str(settings.chat_id).startswith("-100") or not 0 < message_id < 2**31:
                    raise ValueError()
                if not 0 < size <= MAX_FILE_BYTES:
                    self.reply(413)
                    return
                data = self.rfile.read(size)
                if len(data) != size:
                    raise ValueError()
                cursor = events.import_pdf(settings.chat_id, message_id, data)
            except (ValueError, TimeoutError):
                self.reply(400)
                return
            except sqlite3.Error:
                LOG.error("Could not save recovered PDF")
                self.reply(503)
                return
            self.reply_json(200, {"messageId": message_id, "cursor": cursor})

        def do_GET(self):
            url = urlsplit(self.path)
            if not self.authorized("Authorization", "Bearer " + settings.feed_token):
                self.reply(401)
                return
            try:
                if url.path == FEED_PATH:
                    query = parse_qs(url.query)
                    after = int(query.get("after", ["0"])[0])
                    limit = int(query.get("limit", ["50"])[0])
                    if not 0 <= after <= 2**63 - 1 or not 1 <= limit <= 200:
                        raise ValueError()
                    order = query.get("order", ["oldest"])[0]
                    if order == "newest":
                        before = int(query["before"][0]) if "before" in query else None
                        media = query.get("media", ["all"])[0]
                        if (before is not None and not 0 < before <= 2**63 - 1
                                or media not in {"board", "all", "images", "pdf", "reports", "review"}):
                            raise ValueError()
                        self.reply_json(200, events.latest(settings.chat_id, before, limit, media, config))
                    elif order == "oldest":
                        self.reply_json(200, events.page(settings.chat_id, after, limit))
                    else:
                        raise ValueError()
                    return
                match = re.fullmatch(re.escape(MEDIA_PATH) + r"/([0-9]{1,18})/(preview|original)", url.path)
                if match:
                    file_id = events.photo_id(settings.chat_id, int(match[1]), match[2])
                    if file_id is None:
                        self.reply(404)
                    else:
                        self.reply(200, telegram.download(file_id, "image/jpeg"), "image/jpeg")
                    return
                match = re.fullmatch(re.escape(DOCUMENT_PATH) + r"/([0-9]{1,18})", url.path)
                if match:
                    document = events.document(settings.chat_id, int(match[1]))
                    if document is None:
                        self.reply(404)
                    else:
                        file_id, details, recovered_contents = document
                        if not details["downloadable"]:
                            raise FileTooLarge("File exceeds the Bot API download limit")
                        content_type = details["contentType"]
                        data = recovered_contents if recovered_contents is not None else telegram.download(file_id, content_type)
                        self.reply(200, data, content_type, download=True)
                    return
            except ValueError:
                self.reply(400)
                return
            except FileTooLarge as exc:
                self.reply_json(413, {"error": str(exc)})
                return
            except TelegramError as exc:
                LOG.warning("Could not download attachment: %s", exc)
                self.reply(502)
                return
            except sqlite3.Error:
                LOG.error("Could not read the SQLite queue")
                self.reply(503)
                return
            self.reply(404)

        def log_message(self, *_args):
            # Keep update bodies, request paths and credentials out of logs.
            pass

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", nargs="?", choices=["serve", "discover-chat", "register-webhook", "status"],
                        default="serve")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        telegram = Telegram(bot_token())
        if args.command == "discover-chat":
            updates = telegram.api("getUpdates", limit=100, allowed_updates=json.dumps(["message"]))
            groups = {}
            for update in updates:
                chat = update.get("message", {}).get("chat", {})
                if chat.get("type") in {"group", "supergroup"}:
                    groups[chat["id"]] = chat.get("title", "")
            print(json.dumps(groups, ensure_ascii=False))
        elif args.command == "register-webhook":
            origin = urlsplit(os.environ.get("TELEGRAM_RELAY_PUBLIC_ORIGIN", ""))
            if (origin.scheme != "https" or not origin.hostname or origin.username or origin.password
                    or origin.path not in {"", "/"} or origin.query or origin.fragment):
                raise ValueError("Set TELEGRAM_RELAY_PUBLIC_ORIGIN to the public https:// origin")
            telegram.api("setWebhook", url=origin.geturl().rstrip("/") + WEBHOOK_PATH,
                         secret_token=required("TELEGRAM_WEBHOOK_SECRET", SECRET_PATTERN),
                         allowed_updates=json.dumps(["message", "edited_message"]))
            print("Webhook registered")
        elif args.command == "status":
            status = telegram.api("getWebhookInfo")
            print(json.dumps({"registered": bool(status.get("url")), "pending": status.get("pending_update_count"),
                              "lastError": status.get("last_error_message")}, ensure_ascii=False))
        else:
            settings = Settings.from_env()
            config = AnalysisConfig.from_env()
            events = Events(settings.database_path)
            if config.since > 0:
                events.clear_out_of_scope_analyses(settings.chat_id, config)
            handler = handler_for(settings, events, telegram, config)
            stop = Event()
            with ThreadingHTTPServer(("127.0.0.1", settings.port), handler) as server:
                if config.enabled:
                    worker = ReportWorker(events, settings.chat_id, telegram, TelegramError, config, OpenAIReporter(config))
                    Thread(target=worker.run, args=(stop,), name="telegram-reports", daemon=True).start()
                LOG.info("Telegram relay listening on loopback port %s", settings.port)
                try:
                    server.serve_forever()
                finally:
                    stop.set()
    except (ValueError, TelegramError, OSError, sqlite3.Error) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
