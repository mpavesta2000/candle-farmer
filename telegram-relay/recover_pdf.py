"""Download one permitted PDF from the relay's Telegram supergroup."""

import argparse
import asyncio
from getpass import getpass
from http.client import HTTPConnection
import os
from pathlib import Path
import re

from relay import IMPORT_PATH, MAX_FILE_BYTES, Settings, bot_token, matches_file_type, required


def original_message(link, chat_id):
    match = re.fullmatch(r"https://t\.me/c/([1-9][0-9]*)/([1-9][0-9]*)", link)
    if not match:
        raise ValueError("Use Copy Message Link on the PDF in the company group")
    channel_id, message_id = map(int, match.groups())
    if int(f"-100{channel_id}") != chat_id:
        raise ValueError("That message is outside the relay's configured group")
    if message_id > 2**31 - 1:
        raise ValueError("Message ID is outside Telegram's supported range")
    return channel_id, message_id


async def fetch_pdf(api_id, api_hash, token, channel_id, message_id):
    from telethon import TelegramClient, errors, functions, types
    from telethon.sessions import MemorySession

    client = TelegramClient(MemorySession(), api_id, api_hash, receive_updates=False, flood_sleep_threshold=0)
    try:
        await client.start(bot_token=token)
        peer = types.InputChannel(channel_id, 0)
        lookup = await client(functions.channels.GetChannelsRequest(id=[peer]))
        group = next((chat for chat in lookup.chats
                      if isinstance(chat, types.Channel) and chat.id == channel_id), None)
        if group is None:
            raise ValueError("Telegram did not give this bot access to the group")
        if group.noforwards:
            raise ValueError("The group has content protection enabled")

        peer = types.InputChannel(channel_id, group.access_hash or 0)
        result = await client(functions.channels.GetMessagesRequest(
            channel=peer, id=[types.InputMessageID(message_id)]
        ))
        message = next((item for item in result.messages
                        if isinstance(item, types.Message) and item.id == message_id), None)
        if message is None:
            raise ValueError("Telegram did not return that message to the bot")
        if message.noforwards:
            raise ValueError("The message has content protection enabled")
        if not isinstance(message.media, types.MessageMediaDocument):
            raise ValueError("The original message does not contain a document")
        document = message.media.document
        if not isinstance(document, types.Document):
            raise ValueError("Telegram did not return the original document")
        filenames = [item.file_name for item in document.attributes
                     if isinstance(item, types.DocumentAttributeFilename)]
        if document.mime_type != "application/pdf" and not any(name.lower().endswith(".pdf") for name in filenames):
            raise ValueError("This message's document is not a PDF")
        if document.size > MAX_FILE_BYTES:
            raise ValueError("This recovery command handles PDFs up to 20 MB")

        data = await client.download_media(message, bytes)
        if not data or not matches_file_type(data, "application/pdf"):
            raise ValueError("The downloaded file does not look like a PDF")
        return data
    except errors.RPCError as exc:
        raise ValueError(f"Telegram did not complete the lookup ({type(exc).__name__})") from None
    finally:
        if client.is_connected():
            await client.disconnect()


def save_pdf(path, data):
    with open(path, "xb", opener=lambda name, flags: os.open(name, flags, 0o600)) as output:
        output.write(data)


def import_pdf(path, message_id, settings):
    with path.open("rb") as source:
        data = source.read(MAX_FILE_BYTES + 1)
    if len(data) > MAX_FILE_BYTES or not matches_file_type(data, "application/pdf"):
        raise ValueError("Use a recovered PDF up to 20 MB")
    connection = HTTPConnection("127.0.0.1", settings.port, timeout=25)
    try:
        connection.request("POST", IMPORT_PATH, body=data, headers={
            "X-Telegram-Message-Id": str(message_id),
            "X-Telegram-Bot-Api-Secret-Token": settings.webhook_secret,
            "Content-Type": "application/pdf",
        })
        response = connection.getresponse()
        if response.status != 200:
            raise ValueError(f"Relay import returned HTTP {response.status}")
        print(f"Imported Telegram message {message_id} into the relay feed")
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("link")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--output", type=Path)
    action.add_argument("--import-file", type=Path, help="queue a recovered PDF through the local relay")
    args = parser.parse_args()
    try:
        chat_id = int(required("TELEGRAM_CHAT_ID", r"-[1-9][0-9]{0,15}"))
        channel_id, message_id = original_message(args.link, chat_id)
        if args.import_file:
            import_pdf(args.import_file, message_id, Settings.from_env())
            return
        if args.output.exists():
            raise ValueError("The output file already exists")
        token = bot_token()
        api_id = int(input("Telegram API ID: ").strip())
        api_hash = getpass("Telegram API hash: ").strip()
        if api_id <= 0 or not re.fullmatch(r"[0-9a-fA-F]{32}", api_hash):
            raise ValueError("Enter the API ID and API hash from my.telegram.org")
        data = asyncio.run(fetch_pdf(api_id, api_hash, token, channel_id, message_id))
        save_pdf(args.output, data)
        print(f"Saved PDF ({len(data)} bytes) to {args.output}")
    except ImportError as exc:
        if exc.name == "telethon":
            parser.exit(1, "Install Telethon in the recovery environment first.\n")
        raise
    except (ValueError, OSError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
