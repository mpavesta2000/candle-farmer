# Telegram relay for the ERP

This relay runs as a separate process on the England VPS. It accepts Telegram webhooks for one approved group and queues new text, captions, photos, PDFs, image files and message edits in SQLite. The ERP syncs the queue over authenticated HTTPS. Attachments are downloaded via the relay when requested. The existing Binance candle job has its own process.

## 1. Create the bot and get the group ID

1. In BotFather, create a company bot using `/newbot`. Save the token privately on the VPS.
2. If the company has approved automatic collection from the group, use `/setprivacy` in BotFather to disable Group Privacy Mode for this bot. Ask a group admin to add it. The ordinary group messages workflow does not require giving the bot admin rights.
3. Have a group member post a test message after adding the bot. The relay's `discover-chat` command below prints the IDs and names of groups seen in pending messages. Use the approved group's negative ID. Run this before registering a webhook for this bot.

[Telegram Group Privacy Mode](https://core.telegram.org/bots/features#privacy-mode)

## 2. Install the isolated service on the VPS

The example uses the existing Nginx on a Linux VPS with systemd and Python 3.10 or later. From the checked-out `telegram-relay` directory, run these on the England VPS.

```sh
python3 --version
sudo install -d -m 0755 /opt/candle-farmer/telegram-relay
sudo install -m 0644 relay.py /opt/candle-farmer/telegram-relay/relay.py
sudo install -m 0644 telegram-relay.service /etc/systemd/system/candle-telegram-relay.service
sudo install -m 0600 relay.env.example /etc/candle-telegram-relay.env
sudoedit /etc/candle-telegram-relay.env
```

Fill in the token and set `TELEGRAM_RELAY_PUBLIC_ORIGIN` to the CMS's current HTTPS origin, for example `https://cms.example.com`. Generate two different random values with `openssl rand -hex 32`, one for the Telegram webhook secret and one for the ERP read token. Once the bot is added and the group has a new message, discover the group ID.

```sh
sudo sh -c 'set -a; . /etc/candle-telegram-relay.env; python3 /opt/candle-farmer/telegram-relay/relay.py discover-chat'
```

Set `TELEGRAM_CHAT_ID` in the environment file. Keep the file private. Start the relay.

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now candle-telegram-relay
sudo systemctl status candle-telegram-relay
```

## 3. Connect Telegram to the relay

Use the CMS's existing HTTPS hostname and certificate on the England VPS. Add the two locations from `nginx-location.conf` inside the CMS site's existing HTTPS `server { }` block, alongside its Spring Boot locations. Keep the CMS upstream and its existing routes as configured. The relay listens separately on loopback port 8788. If that port is already in use, choose a free port and set it in both the relay environment and the two Nginx locations.

If your Nginx configuration uses a snippets directory, copy `nginx-location.conf` there and add an `include` inside that HTTPS server block. Confirm your CMS homepage and the relay route both respond after the reload. An unauthenticated request to `https://cms.example.com/telegram-relay/v1/events` should return HTTP 401.

```sh
sudo nginx -t
sudo systemctl reload nginx
sudo sh -c 'set -a; . /etc/candle-telegram-relay.env; python3 /opt/candle-farmer/telegram-relay/relay.py register-webhook'
sudo sh -c 'set -a; . /etc/candle-telegram-relay.env; python3 /opt/candle-farmer/telegram-relay/relay.py status'
```

Once the webhook is registered, post a new photo and a PDF in the approved group. The webhook authenticates each delivery, stores it before acknowledging, and ignores protected messages and updates from other chats. Telegram delivers new updates to the service without relying on your phone. Earlier history is outside this live feed.

[Telegram webhook registration](https://core.telegram.org/bots/api#setwebhook)

## 4. Verify the connection from the ERP server

Run this from the machine that hosts the ERP. Use the CMS hostname and the ERP relay read token. A JSON response containing the test message confirms the server-to-server route. An empty event list with HTTP 200 confirms access and means there's no queued item after that cursor.

```sh
read -rsp 'Relay read token: ' RELAY_READ_TOKEN
printf '\n'
curl --fail --show-error --silent \
  -H "Authorization: Bearer $RELAY_READ_TOKEN" \
  'https://cms.example.com/telegram-relay/v1/events?after=0&limit=10'
unset RELAY_READ_TOKEN
```

The ERP inbox uses `order=newest`, `media=board|reports|review|all|images|pdf`, and sends the previous page's `nextBefore` as `before`. It shows the most recent revision of each message. The ascending feed also continues to accept `nextCursor` as the next request's `after`. The API includes `albumId` for grouping photos. The `photo.preview` and `photo.original` relative paths use the same read token and should be fetched by the ERP server. PDFs and images sent as documents use `document.download` when available. The object includes the original display name, MIME type, declared size, and a `downloadable` flag. Keep thumbnails and file downloads behind the ERP's ROOT permission. Treat text, captions, and filenames as plain text in the ERP.

The hosted Telegram Bot API downloads files up to 20 MB. Known larger files appear in the feed with their metadata, but have no download link. [Telegram file downloads](https://core.telegram.org/bots/api#getfile)

## Updating an existing relay

After pulling the update on the VPS, restart the relay. It upgrades its SQLite queue in place.

```sh
sudo systemctl restart candle-telegram-relay
```

To queue a PDF already saved by the recovery helper, run this on the relay host with the original message link and its local PDF path:

```sh
cd /opt/candle-farmer/telegram-relay
(
  set -a
  . /etc/candle-telegram-relay.env
  set +a
  python3 -B recover_pdf.py 'https://t.me/c/1234567890/4' --import-file /root/telegram-message-4.pdf
)
```

The import checks the group in the link and submits the PDF to a loopback-only endpoint using the webhook secret. Repeating it keeps one recovered entry for that message. The PDF is stored with the queue and served through the authenticated document endpoint. Keep the internal import route out of the public Nginx locations.

For the ERP inbox, set `TELEGRAM_RELAY_ORIGIN` to the relay's HTTPS origin and `TELEGRAM_FEED_TOKEN` to its read token in the ERP's private service environment. Open the inbox at `/admin/telegram-inbox` with a ROOT account. For this relay, the England VPS retains the SQLite queue across restarts. Review storage and retention with the company before enabling sustained collection. The feed serves only the configured group. Use a dedicated relay database for this integration.

## Analyze reports on the ERP using its helper's provider

The relay exposes the configured group ID and submitted messages in the authenticated ascending feed. Messages carry `submittedBy` only when a non-anonymous, non-forwarding author adds `#erp_ai` on its own line. The ERP checks its configured author IDs and cutoff before fetching a source file. It uses the existing `ERP_HELP_API_BASE_URL`, `ERP_HELP_API_KEY` and `ERP_HELP_MODEL` for Responses requests, and stores the resulting reports in the ERP database.

For this setup, leave relay-side AI disabled. Set `TELEGRAM_AI_AUTHOR_IDS` and `TELEGRAM_AI_SINCE` (an ISO UTC timestamp) in the ERP process environment, along with its existing relay origin and feed token. Start the updated ERP. Once an enrolled, informed author sends a new tagged report, the dashboard processes it while the ERP is running. The same withdrawal procedure applies if the author removes the tag.

If you are enrolling yourself and are a group administrator, list the numeric administrator IDs on the relay host using the existing bot:

```bash
(
  cd /opt/candle-farmer/telegram-relay || exit 1
  set -a
  . /etc/candle-telegram-relay.env
  set +a
  python3 -B - <<'PY'
import os
from relay import Telegram, bot_token

for entry in Telegram(bot_token()).api("getChatAdministrators", chat_id=int(os.environ["TELEGRAM_CHAT_ID"])):
    user = entry["user"]
    if not user.get("is_bot"):
        name = user.get("username") or user.get("first_name", "")
        print(user["id"], "".join(character for character in name if character.isprintable()))
PY
)
```

## Optional AI analysis on the relay host

The ROOT dashboard at `/admin/telegram-inbox` shows Persian summaries, extracted vehicle rows, open requests and figures to verify. Analysts can open the original source in each report. Analysis runs in a background worker on the relay host and stores its output in the same queue.

Telegram permits exceptions for specific content only with the continued, informed, individual agreement of all relevant users. Share how reports will be sent to OpenAI, what is extracted and retained, and how to withdraw. Enroll only the Telegram numeric IDs of authors who have agreed. An enrolled author adds `#erp_ai` on its own line of the text or caption to submit that specific company report. The author must have permission from any other relevant person included in it. Forwarded posts are excluded, and a marker on an album caption does not authorize its other photos. To withdraw a report, edit the post and remove the marker. To withdraw ongoing participation, remove the author ID and restart the relay. To remove the last author, leave the author list explicitly empty. Images and PDFs supported by the relay and provider are processed directly. Any unsupported or unreadable report stays visible for review.

Edit `/etc/candle-telegram-relay.env` privately on the England VPS. Set `TELEGRAM_AI_API_KEY` to the OpenAI project key, `TELEGRAM_AI_AUTHOR_IDS` to a comma-separated list of consenting author IDs, and `TELEGRAM_AI_SINCE` to the UTC time to begin collecting new reports, using ISO 8601 such as `2026-12-05T18:00:00Z`. The optional `TELEGRAM_AI_MODEL` defaults to `gpt-4.1-mini`. Choose a vision-capable model with structured outputs if overriding it.

Restart only `candle-telegram-relay` after pulling the relay version with `report_analysis.py`. Use one newly marked test message from an enrolled author and refresh the ERP dashboard. The API key belongs only on the relay. The ERP continues to use its relay feed token and enforces ROOT access.

[Telegram content licensing](https://telegram.org/tos/content-licensing) · [OpenAI file inputs](https://developers.openai.com/api/docs/guides/file-inputs)

## Local test

```sh
python3 -B -m unittest -v test_relay
```
